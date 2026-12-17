"""Require named qualification fixtures even when discovery would silently pass."""

import unittest


REQUIRED = {
    "test_payload.PayloadTests": (
        "x64_pe_rejected_on_windows_arm", "linux_requires_static_native_image",
        "build_metadata", "zip_content_verified_after_extraction", "unsafe_zip_members",
        "tar_mode_and_links", "bundle_identity",
    ),
    "test_smoke.SmokeTests": (
        "downloaded_installation", "version", "startup",
        "owner_and_telnet", "operator_session", "telnet_failure",
        "guard_loss", "shutdown_requires_order_and_success",
        "late_clean_exit", "stalled_shutdown_forces_cleanup_and_fails", "guard_deadline",
    ),
    "test_report.EvidenceTests": (
        "exact_case_required", "full_attempt", "missing_or_skipped", "identity", "bundle",
    ),
}


def require_pass(result, count):
    if (not count or result.testsRun != count or result.skipped or result.expectedFailures
            or not result.wasSuccessful()):
        raise RuntimeError("required qualification fixtures did not all pass")


if __name__ == "__main__":
    cases = [f"{owner}.test_{name}" for owner, names in REQUIRED.items() for name in names]
    suite = unittest.defaultTestLoader.loadTestsFromNames(cases)
    require_pass(unittest.TextTestRunner(verbosity=2).run(suite), len(cases))
