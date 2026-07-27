#!/usr/bin/env python3
# Copyright (C) 2026 The Android Open Source Project
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import base64
from contextlib import contextmanager
from enum import Enum
import fcntl
from functools import lru_cache
import getpass
import json
import os
from pathlib import Path
import pty
import re
import select
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import termios
from typing import Dict, List, Optional, Tuple
import uuid
import xml.etree.ElementTree as ET

from run_e2e_test_utils.colors import CYAN, GREEN, NC, RED, YELLOW
from run_e2e_test_utils.mount import diff_paths, get_unnamespaced_path


class TestRunner(Enum):
    CATBOX = "catbox"
    ATEST = "atest"

    def __str__(self):
        return self.value


class DeviceManager(Enum):
    CVD = "cvd"
    PODCVD = "podcvd"

    def __str__(self):
        return self.value

    @lru_cache(maxsize=1)
    def get_cwd_and_env(
        self,
    ) -> Tuple[Optional[str], Optional[Dict[str, str]]]:
        """Resolves working directory and environment variables for podcvd/cvd."""
        if self != DeviceManager.PODCVD:
            return None, None

        android_build_top = Path(os.environ["ANDROID_BUILD_TOP"])

        # When using mount namespaces (such as repo_spread or http://go/android-fast-dev),
        # `podcvd` internally delegates subcommands to the host `podman` engine running
        # outside the mount namespace.
        # Therefore:
        # 1. `cwd` must be set to an unnamespaced host path (such as unnamespaced ANDROID_BUILD_TOP)
        #    so podman does not fail trying to `chdir` into a namespaced CWD that does not
        #    exist on the host filesystem.
        # 2. Build output environment variables (`ANDROID_HOST_OUT`, `ANDROID_PRODUCT_OUT`,
        #    etc.) must be resolved to their canonical host paths so podman can locate and
        #    bind-mount the output directories into the Cuttlefish container.
        cwd = str(get_unnamespaced_path(android_build_top))
        env = os.environ.copy()
        for var in [
            "ANDROID_HOST_OUT",
            "ANDROID_SOONG_HOST_OUT",
            "ANDROID_PRODUCT_OUT",
            "OUT_DIR",
        ]:
            if var in env:
                orig_path = Path(env[var])
                resolved_path = get_unnamespaced_path(orig_path)
                if resolved_path != orig_path:
                    old_str, new_str = diff_paths(orig_path, resolved_path)
                    print(
                        f"Updated {CYAN}{var}{NC} for podcvd:\n"
                        f"  from: {old_str}\n"
                        f"  to:   {new_str}"
                    )
                    env[var] = str(resolved_path)

        return cwd, env

    def run(self, args: List[str], **kwargs) -> subprocess.CompletedProcess:
        """Executes a subcommand using this device manager with unnamespaced cwd and env."""
        if "cwd" in kwargs or "env" in kwargs:
            raise ValueError(
                "Custom 'cwd' or 'env' parameters cannot be passed to"
                " DeviceManager.run; they are managed automatically."
            )
        cwd, env = self.get_cwd_and_env()
        return run_command(
            [str(self)] + args,
            cwd=cwd,
            env=env,
            **kwargs,
        )


def check_podcvd_setup() -> None:
    """Checks if podcvd is installed and properly initialized."""
    if shutil.which("podcvd") is None:
        print_large(
            "Error: 'podcvd' binary not found.\n"
            "Please install the cuttlefish-podcvd package:\b"
            "  sudo apt install -y cuttlefish-podcvd",
            color=RED,
        )
        sys.exit(1)

    user_config = Path("/etc/podcvd.users")
    username = getpass.getuser()
    initialized = False
    if user_config.exists():
        try:
            with open(user_config, "r") as f:
                for line in f:
                    if line.strip().startswith(f"{username}:"):
                        initialized = True
                        break
        except Exception:
            pass

    if not initialized:
        print_large(
            "Error: podcvd is not initialized for user '{username}'.\n"
            "Please run podcvd-setup at least once after installation:\n"
            "  podcvd-setup",
            color=RED,
        )
        sys.exit(1)


class TestResult:

    def __init__(
        self, test_name: str, success: bool, invocation_summary: Optional[str]
    ):
        self.test_name = test_name
        self.success = success
        self.invocation_summary = invocation_summary


class TestResults:

    def __init__(self):
        self.__results = list()

    def set(self, result: TestResult) -> None:
        self.__results.append(result)

    def extend(self, other: "TestResults") -> None:
        self.__results.extend(other.__results)

    def any_failed(self) -> bool:
        return any(not result.success for result in self.__results)

    def get_failed_test_names(self) -> List[str]:
        return [
            result.test_name for result in self.__results if not result.success
        ]

    def get_success_test_names(self) -> List[str]:
        return [result.test_name for result in self.__results if result.success]

    def get_invocation_summaries(self) -> List[str]:
        return [
            result.invocation_summary
            for result in self.__results
            if result.invocation_summary is not None
        ]


@contextmanager
def signal_handler(signum, handler):
    """A context manager to temporarily set a signal handler."""
    original_handler = signal.getsignal(signum)
    try:
        signal.signal(signum, handler)
        yield
    finally:
        signal.signal(signum, original_handler)


def print_large(text: str, color: str = YELLOW) -> None:
    """Prints a formatted separator with the given text."""
    print()
    print(f"{color}{'=' * 80}")
    print(f"{text}")
    print(f"{'=' * 80}{NC}")
    print()


def run_command(
    command: List[str],
    *,
    check: bool = True,
    env: Optional[Dict[str, str]] = None,
    capture_output: bool = False,
    stdin: Optional[int] = None,
    cwd: Optional[str] = None,
) -> subprocess.CompletedProcess:
    """Runs a shell command.

    Args:
        command: The command to run.
        check: Whether to raise an exception if the command fails (default:
          True).
        env: The environment variables to use.
        capture_output: Whether to capture the output.
        stdin: The standard input to use.

    Returns:
        The result of the command execution.
    """
    print(f"{CYAN}Executing: {' '.join(command)}{NC}")
    try:
        return subprocess.run(
            command,
            check=check,
            env=env,
            text=True,
            capture_output=capture_output,
            stdin=stdin,
            cwd=cwd,
        )
    except FileNotFoundError:
        print(f"{RED}Error: Command not found: {command[0]}{NC}")
        raise


def setup_devices(
    *,
    cvd_config_dir: Path,
    device_count: int,
    is_ivi: bool,
    device_manager: DeviceManager,
) -> List[str]:
    """Sets up `device_count` Cuttlefish virtual devices.

    Args:
        cvd_config_dir: The directory containing the CVD config files.
        device_count: The number of devices to set up.
        is_ivi: Whether to set up IVI devices.
        device_manager: The device manager to use.

    Returns:
        A list of ADB serials of the set up devices.
    """
    print(f"Setting up {device_count} device(s) using {device_manager}...")

    # Ensure a clean state before starting (these commands may fail if the state
    # is already clean, hence `check=False`)
    device_manager.run(["reset", "-y"], check=False)
    device_manager.run(["clear"], check=False)

    adb_serials: List[str] = list()
    configs: List[str] = []
    extra_args_list: List[str] = []
    for i in range(1, device_count + 1):
        config = f"sdv_ivi_instance{i}" if is_ivi else f"sdv_core_instance{i}"
        enable_someip = "true" if i == 1 else "false"
        extra_args = f"androidboot.sdv.someip.enable={enable_someip}"

        # Simply passing an additional boot argument to device's `create`
        # command actually overrides `extra_bootconfig_args`'s default value. So
        # instead, we have to load extra_bootconfig_args from JSON preset config
        # and then append our custom flags to it.
        cvd_config_file = cvd_config_dir / f"cvd_config_{config}.json"
        if cvd_config_file.exists():
            try:
                with open(cvd_config_file, "r") as f:
                    config_data = json.load(f)
                base_bootconfig = config_data.get("extra_bootconfig_args", "")
                if base_bootconfig:
                    extra_args = f"{base_bootconfig} {extra_args}"
            except Exception as e:
                print(
                    "Warning: Failed to parse/read config file"
                    f" {cvd_config_file}: {e}"
                )

        configs.append(config)
        extra_args_list.append(extra_args)

    extra_args_base64_list = [
        base64.b64encode(extra_args.encode()).decode()
        for extra_args in extra_args_list
    ]

    result = device_manager.run(
        [
            "create",
            f"--num_instances={device_count}",
            f"--config={','.join(configs)}",
            # We use `--extra_bootconfig_args_base64` instead of `--extra_bootconfig_args` because
            # cvd splits unencoded option strings at commas to separate arguments across instances.
            # Base64-encoding ensures that any commas within the bootconfig arguments are preserved
            # and not misinterpreted as instance delimiters.
            f"--extra_bootconfig_args_base64={','.join(extra_args_base64_list)}",
            "--report_anonymous_usage_stats=n",
        ],
        capture_output=True,
        stdin=subprocess.DEVNULL,
    )
    result_json = json.loads(result.stdout)
    for inst in result_json["instances"]:
        adb_serials.append(inst["adb_serial"])
    return adb_serials


def print_summary(results: TestResults) -> None:
    """Prints a summary of all test runs."""
    print_large("Test Run Summary", color=CYAN)

    for test_name in results.get_success_test_names():
        print(f"- {test_name} {GREEN}SUCCESS{NC}")
    for test_name in results.get_failed_test_names():
        print(f"- {test_name} {RED}FAILURE{NC}")

    print()
    for invocation_summary in results.get_invocation_summaries():
        print(invocation_summary)


def parse_catbox_result(result_dir: Path) -> bool:
    """Parses the test_result.xml from catbox to determine whether the test succeeded."""
    xml_path = result_dir / "test_result.xml"
    if not xml_path.exists():
        print(f"{RED}Error: test_result.xml not found in {result_dir}{NC}")
        return False

    try:
        tree = ET.parse(xml_path)
        root = tree.getroot()

        modules_total = sum(
            int(s.get("modules_total", "0")) for s in root.findall("Summary")
        )

        if modules_total == 0:
            print(f"{RED}No tests modules have been found")
            return False

        failed_count = sum(
            int(s.get("failed", "0")) for s in root.findall("Summary")
        )
        modules_done = sum(
            int(s.get("modules_done", "0")) for s in root.findall("Summary")
        )

        if failed_count == 0 and modules_done == modules_total:
            return True

        print(
            f"{RED}{failed_count} test(s) failed,"
            f" {modules_done}/{modules_total} module(s) completed.{NC}"
        )
        return False
    except ET.ParseError as e:
        print(f"{RED}Error parsing {xml_path}: {e}{NC}")
        return False


def stream_and_parse_command(
    command: List[str],
    env: Dict[str, str],
    stdout_line_regex: str,
) -> Tuple[int, Optional[str]]:
    """Runs a command and streams its output to the terminal.

    At the same time, the output is parsed by `stdout_line_regex`, which is
    executed on every line of output. Returns the returncode and the matched
    output, if found.
    """
    print(f"{CYAN}Executing: {' '.join(command)}{NC}")

    stdout_match: Optional[str] = None
    pty_parent, pty_child = pty.openpty()

    # Define a signal handler for terminal window size changes, which updates
    # the `pty_parent`'s window size on changes. This ensures that the fancy
    # rolling atest output works correctly.
    def _sigwinch_handler():
        """Signal handler for SIGWINCH to resize the PTY."""
        try:
            ts = os.get_terminal_size()
            winsize = struct.pack("HHHH", ts.lines, ts.columns, 0, 0)
            fcntl.ioctl(pty_parent, termios.TIOCSWINSZ, winsize)
        except OSError:
            # This can happen if the PTY is already closed.
            pass

    # Set the initial size of the PTY.
    _sigwinch_handler()

    with (
        signal_handler(
            signal.SIGWINCH, lambda _signum, _frame: _sigwinch_handler()
        ),
        subprocess.Popen(
            command,
            stdin=pty_child,
            stdout=pty_child,
            stderr=pty_child,
            env=env,
        ) as process,
    ):
        os.close(pty_child)

        def _parse_and_update_match(line: str):
            nonlocal stdout_match
            if stdout_match:
                return
            match = re.search(stdout_line_regex, line)
            if match:
                stdout_match = match.group(1)

        # `buffer` is used to accumulate the program's output. It is necessary,
        # because the `os.read` call below may read less than a line.
        buffer = ""
        while True:
            try:
                # Wait until the pty_parent is ready to be read before
                # attempting to call `os.read`. Without this, atest seems to
                # hang for >10 seconds once it finishes.
                ready_to_read, _, _ = select.select([pty_parent], [], [], 0.1)
                if not ready_to_read:
                    # Timeout occurred, check if the process has exited.
                    if process.poll() is not None:
                        # Process has exited, break the loop.
                        break
                    else:
                        # Process is still running, wait for `ready_to_read`
                        # again.
                        continue

                data = os.read(pty_parent, 1024).decode("utf-8")
                if not data:  # An empty read means EOF.
                    break

                sys.stdout.write(data)

                buffer += data
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    _parse_and_update_match(line)

            except OSError:
                # This is expected when the child process closes the PTY.
                break
        os.close(pty_parent)

    # Process any remaining data in the buffer after the loop.
    _parse_and_update_match(buffer)

    return process.returncode, stdout_match


def run_test_with_catbox(
    *,
    test_name: str,
    device_count: int,
    adb_serials: List[str],
    catbox_binary: Path,
    catbox_dir: Path,
    is_ivi: bool,
) -> Tuple[bool, Optional[Path], str]:
    """Runs a test using catbox."""

    serials = adb_serials[:device_count]
    test_env = os.environ.copy()
    if not is_ivi:
        test_env["NOTIFY_AS_NATIVE"] = ",".join(serials)

    catbox_args: List[str] = []
    for i, serial in enumerate(serials):
        catbox_args.extend([f"--{{device{i+1}}}serial", serial])

    if device_count in [1, 2, 3]:
        catbox_args.extend([
            "--mobly-config-file-name",
            (
                f"sdv_{['one', 'two', 'three'][device_count - 1]}_device{'s' if device_count > 1 else ''}_config_local.yaml"
            ),
        ])
    else:
        raise Exception(f"Unexpected device count: {device_count}")

    returncode, log_file = stream_and_parse_command(
        command=[
            str(catbox_binary),
            "run",
            "commandAndExit",
            test_name,
        ]
        + catbox_args,
        env=test_env,
        stdout_line_regex=r"ProtoResultReporter: process final logs: (.+)",
    )
    if returncode != 0:
        # Catbox should always return with an exit code of 0, regardless of
        # whether the test failed or not. A non-0 exit code is akin to an infra
        # error.
        raise Exception(
            f"Catbox test execution failed (returncode: {returncode})."
        )

    test_result_dir = (Path(catbox_dir) / "results/latest").resolve()
    test_log_dir = Path(log_file).parent if log_file else None

    invocation_summary_path = test_result_dir / "invocation_summary.txt"

    return (
        parse_catbox_result(test_result_dir),
        test_log_dir,
        invocation_summary_path.read_text(),
    )


def run_test_with_atest(
    *,
    atest_test_name: str,
    device_count: int,
    adb_serials: List[str],
    is_ivi: bool,
) -> Tuple[bool, Optional[Path]]:
    serials = adb_serials[:device_count]
    test_env = os.environ.copy()
    if not is_ivi:
        test_env["NOTIFY_AS_NATIVE"] = ",".join(serials)

    returncode, test_log_dir = stream_and_parse_command(
        command=["atest", atest_test_name],
        env=test_env,
        stdout_line_regex=r"Atest results and logs directory: (.+)",
    )
    return returncode == 0, Path(test_log_dir) if test_log_dir else None


def run_test_batch(
    *,
    device_count: int,
    test_names: List[str],
    test_runner: TestRunner,
    cvd_config_dir: Path,
    catbox_binary: Path,
    catbox_dir: Path,
    sdv_catbox_config_dir: Path,
    is_ivi: bool,
    device_manager: DeviceManager,
) -> TestResults:
    """Runs a batch of tests that require the same number of devices."""
    results = TestResults()

    if not test_names:
        return results

    adb_serials = setup_devices(
        cvd_config_dir=cvd_config_dir,
        device_count=device_count,
        is_ivi=is_ivi,
        device_manager=device_manager,
    )

    for test_num, test_name in enumerate(test_names):
        print_large(f"Running test: {test_name}")

        success = False
        test_log_dir: Optional[Path] = None
        invocation_summary: Optional[str] = None
        try:
            if test_runner == TestRunner.CATBOX:
                success, test_log_dir, invocation_summary = (
                    run_test_with_catbox(
                        test_name=test_name,
                        device_count=device_count,
                        adb_serials=adb_serials,
                        catbox_binary=catbox_binary,
                        catbox_dir=catbox_dir,
                        is_ivi=is_ivi,
                    )
                )
            elif test_runner == TestRunner.ATEST:
                atest_test_name = get_atest_name_for_test(
                    test_name, sdv_catbox_config_dir
                )
                success, test_log_dir = run_test_with_atest(
                    atest_test_name=atest_test_name,
                    device_count=device_count,
                    adb_serials=adb_serials,
                    is_ivi=is_ivi,
                )
        except subprocess.CalledProcessError:
            success = False

        msg = f"Test {'succeeded' if success else 'failed'}: {test_name}"
        if test_log_dir is not None:
            msg += "\nDetailed test run information:"
            msg += f"\n- Logs: {test_log_dir}"
        print_large(msg, color=GREEN if success else RED)

        results.set(TestResult(test_name, success, invocation_summary))

        if not success:
            # Reset devices for the next test if this one failed
            if test_num < len(test_names) - 1:
                print("Resetting devices due to test failure...")
                adb_serials = setup_devices(
                    cvd_config_dir=cvd_config_dir,
                    device_count=device_count,
                    is_ivi=is_ivi,
                    device_manager=device_manager,
                )

    return results


def get_device_count_for_test(
    test_name: str, sdv_catbox_config_dir: Path
) -> int:
    """Parses the test's XML config to determine the required device count."""
    config_path = sdv_catbox_config_dir / f"{test_name}.xml"
    if not config_path.exists():
        raise Exception(
            f"Unable to determine device count for test '{test_name}': config"
            f" path {config_path} does not exist."
        )

    tree = ET.parse(config_path)
    template = tree.find(".//template-include[@name='device-config']")
    if template is None:
        raise Exception(
            f"Unable to determine device count for test '{test_name}':"
            " unexpected XML structure."
        )

    device_config = template.get("default", "")
    if "one-device" in device_config:
        return 1
    if "two-devices" in device_config:
        return 2
    if "three-devices" in device_config:
        return 3

    raise Exception(
        f"Unable to determine device count for test '{test_name}': unsupported"
        f" device config '{device_config}'."
    )


def get_atest_name_for_test(test_name: str, sdv_catbox_config_dir: Path) -> str:
    """Parses the test's XML config to determine test's atest name."""
    config_path = sdv_catbox_config_dir / f"{test_name}.xml"
    if config_path.exists():
        tree = ET.parse(config_path)
        # We actually parse the value of mobly-host:mobly-par-file-name which is
        # in fact the atest name
        option = tree.find(".//option[@name='mobly-host:mobly-par-file-name']")
        if option is not None:
            atest_name = option.get("value")
            if atest_name:
                return atest_name

    raise Exception(f"Unable to determine atest name for test: {test_name}")


def run_all_tests(
    *,
    test_names: List[str],
    test_runner: TestRunner,
    cvd_config_dir: Path,
    catbox_dir: Path,
    catbox_binary: Path,
    sdv_catbox_config_dir: Path,
    is_ivi: bool,
    device_manager: DeviceManager,
) -> None:
    """Categorizes and runs all specified tests."""
    # Build necessary targets
    if test_runner == TestRunner.CATBOX:
        run_command(["m", "catbox"])

    all_results = TestResults()

    # Categorize tests by device count
    test_batches: Dict[int, List[str]] = {}
    for test_name in test_names:
        device_count = get_device_count_for_test(
            test_name, sdv_catbox_config_dir
        )
        test_batches.setdefault(device_count, []).append(test_name)

    # Run tests
    for device_count, test_names in test_batches.items():
        batch_results = run_test_batch(
            device_count=device_count,
            test_names=test_names,
            test_runner=test_runner,
            cvd_config_dir=cvd_config_dir,
            catbox_binary=catbox_binary,
            catbox_dir=catbox_dir,
            sdv_catbox_config_dir=sdv_catbox_config_dir,
            is_ivi=is_ivi,
            device_manager=device_manager,
        )
        all_results.extend(batch_results)

    print_summary(all_results)

    if all_results.any_failed():
        try:
            if sys.stdin.isatty():
                # Clear potential garbage in stdin buffer.
                termios.tcflush(sys.stdin, termios.TCIFLUSH)

            print()
            print()
            reply = input("Some tests failed. Rerun them? (y/N) ").lower()
            if reply == "y":
                print_large("Rerunning failed tests...")
                run_all_tests(
                    test_names=all_results.get_failed_test_names(),
                    test_runner=test_runner,
                    cvd_config_dir=cvd_config_dir,
                    catbox_dir=catbox_dir,
                    catbox_binary=catbox_binary,
                    sdv_catbox_config_dir=sdv_catbox_config_dir,
                    is_ivi=is_ivi,
                    device_manager=device_manager,
                )
        except (EOFError, KeyboardInterrupt):
            # Handle cases where stdin is not available or user interrupts
            print("Skipping rerun prompt.")


def get_all_test_names(sdv_catbox_config_dir: Path) -> List[str]:
    return sorted(
        [p.stem for p in sdv_catbox_config_dir.glob("sdv-*-telemetry-*.xml")]
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run SDV Telemetry end-to-end tests."
    )
    subparsers = parser.add_subparsers(dest="sub_command")
    subparsers.required = True

    # "run" subcommand
    parser_run = subparsers.add_parser("run", help="running tests")
    parser_run.add_argument(
        "--test-runner",
        type=TestRunner,
        choices=list(TestRunner),
        default=TestRunner.CATBOX,
        help="The test runner to use.",
    )
    parser_run.add_argument(
        "--device-manager",
        type=DeviceManager,
        choices=list(DeviceManager),
        default=DeviceManager.CVD,
        help="The device manager to use.",
    )
    parser_run.add_argument(
        "test_names",
        nargs="*",
        help=(
            "Specific test names to run. If not provided, all Telemetry tests"
            " are run."
        ),
    )

    # "list" subcommand
    parser_list = subparsers.add_parser("list", help="listing tests")

    return parser.parse_args()


def main() -> None:
    """Main entry point of the script."""
    if "ANDROID_BUILD_TOP" not in os.environ:
        print(
            f"{RED}ANDROID_BUILD_TOP is missing. Please lunch the Android"
            f" target.{NC}"
        )
        sys.exit(1)

    android_build_top = Path(os.environ["ANDROID_BUILD_TOP"])
    target_product = os.environ["TARGET_PRODUCT"]
    out_dir = os.environ.get("OUT_DIR", "out")

    cvd_config_dir = (
        android_build_top / out_dir / "host/linux-x86/etc/cvd_config"
    )

    catbox_dir = (
        android_build_top / out_dir / "host/linux-x86/catbox/android-catbox"
    )
    catbox_binary = catbox_dir / "tools/catbox-tradefed"

    platform_testing_repo = android_build_top / "platform_testing"
    sdv_catbox_config_dir = (
        platform_testing_repo / "libraries/sdv/sdv_catbox/res/config"
    )

    # TODO: We do not currently support running tests that require both IVI and
    # Core VMs.
    if not ("_ivi_" in target_product or "_core" in target_product):
        raise Exception(f"Unexpected TARGET_PRODUCT: {target_product}")
    is_ivi = "_ivi_" in target_product

    args = parse_args()
    if args.sub_command == "run":
        if args.device_manager == DeviceManager.PODCVD:
            check_podcvd_setup()
            # Isolate the VMs managed by `podcvd` from other runs by setting the
            # environment variable `PODCVD_CLIENT_ID` to a random value, if it
            # isn't already set.
            if "PODCVD_CLIENT_ID" not in os.environ:
                os.environ["PODCVD_CLIENT_ID"] = (
                    f"telemetry_run_e2e_tests_py_{uuid.uuid4().hex}"
                )
                print_large(
                    "PODCVD_CLIENT_ID is not set. Setting it to\n"
                    f"  {os.environ['PODCVD_CLIENT_ID']}",
                    color=YELLOW,
                )

        if args.test_names:
            test_names: List[str] = args.test_names
        else:
            # Find all telemetry test configs and extract their basenames
            test_names = get_all_test_names(sdv_catbox_config_dir)

        run_all_tests(
            test_names=test_names,
            test_runner=args.test_runner,
            cvd_config_dir=cvd_config_dir,
            catbox_dir=catbox_dir,
            catbox_binary=catbox_binary,
            sdv_catbox_config_dir=sdv_catbox_config_dir,
            is_ivi=is_ivi,
            device_manager=args.device_manager,
        )
        return
    elif args.sub_command == "list":
        test_names = get_all_test_names(sdv_catbox_config_dir)
        for test_name in test_names:
            print(test_name)
        return


if __name__ == "__main__":
    main()
