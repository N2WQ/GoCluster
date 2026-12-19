"""Require the publication and retention fixtures on the producer runner."""

import contextlib
import io
import unittest

from fixtures import require_pass


if __name__ == "__main__":
    cases = {
        "test_recovery.RecoveryTests": (
            "window_and_midnight", "missed_and_cancelled", "claim_survives_rerun_and_failure",
            "intervening_runs", "history_integrity", "incomplete_attempt", "entry_points",
        ),
        "test_scheduler.Scheduler": (
            "both_orders_and_repeated_delivery", "three_runs_out_of_order",
            "history_after_rollback_and_manual_rerun", "window_and_current_run_evidence",
            "entry_and_slow_history", "job_and_write_guards", "archive_writer", "archive_workflow",
        ),
        "test_history.HistoryTests": (
            "multi_page_boundary_and_exact_cutoff", "latest_survives_long_idle_period",
            "disallow_rollback_duplicate_or_partial_history", "draft_exception_requires_exact_pending_id",
            "require_immutable_proof_even_for_an_older_release", "explicit_rollback_and_tag_movement",
            "stale_inventory_stops_before_first_delete", "interrupted_release_deletion_retains_the_orphan",
            "unconfirmed_ref_delete_never_retried", "backlog_and_malformed_pagination_are_bounded",
        ),
        "test_release.ReleaseTests": (
            "publish", "publication_day", "capacity", "selection", "collision_and_substitution", "unverified_draft",
            "ambiguous_publication", "trigger_boundary", "rest_boundary", "exact_changelog", "history_gates",
        ),
        "test_archive_history.ArchiveTests": (
            "seed_and_chain", "prediction_and_repair", "guard_publication", "guard_retention",
            "digest_and_members", "conflicted_write", "publish_after_repair", "protected_push",
        ),
    }
    names = [f"{case}.test_{name}" for case, tests in cases.items() for name in tests]
    suite = unittest.defaultTestLoader.loadTestsFromNames(names)
    with contextlib.redirect_stdout(io.StringIO()):
        require_pass(unittest.TextTestRunner(verbosity=2).run(suite), len(names))
