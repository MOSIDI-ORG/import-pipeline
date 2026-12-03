from __future__ import annotations

import threading
import time
import unittest
from unittest.mock import Mock, patch

from mosidi_importservice.compose_test_host_worker import (
    ComposeTestHostWorker, ComposeTestHostWorkerError,
)
from mosidi_importservice.compose_test_release import TestReleaseResult
from mosidi_importservice.docker_test_guard_controller import DockerTestGuardController


def controller(*, loop_active=True, lease_sequence=2):
    value = object.__new__(DockerTestGuardController)
    value.renewal_loop_active = Mock(return_value=loop_active)
    value.lease_status = Mock(return_value={"sequence": lease_sequence})
    value.close = Mock()
    return value


class TestComposeTestHostWorker(unittest.TestCase):
    def test_waits_for_parent_request_then_publishes_once_with_live_loop(self):
        request = threading.Event()
        guard = controller(loop_active=True, lease_sequence=7)
        publish = Mock(return_value=TestReleaseResult(7, True))
        worker = ComposeTestHostWorker(controller=guard, release_requested=request,
                                       signal_directory="/private/signal", timeout_seconds=2)
        with patch("mosidi_importservice.compose_test_host_worker.publish_test_release", publish):
            worker.start()
            self.assertFalse(worker.join(0.03))
            publish.assert_not_called()
            request.set()
            self.assertTrue(worker.join(1))
        self.assertTrue(worker.done)
        self.assertEqual(worker.lease_sequence, 7)
        self.assertIsNone(worker.failure_code)
        publish.assert_called_once_with(guard, signal_directory="/private/signal")
        guard.close.assert_not_called()
        with self.assertRaisesRegex(ComposeTestHostWorkerError, "worker_already_started"):
            worker.start()
        publish.assert_called_once()

    def test_missing_loop_times_out_closed_without_publishing(self):
        request = threading.Event()
        request.set()
        guard = controller(loop_active=False)
        publish = Mock()
        worker = ComposeTestHostWorker(controller=guard, release_requested=request,
                                       signal_directory="/private/signal", timeout_seconds=0.05)
        with patch("mosidi_importservice.compose_test_host_worker.publish_test_release", publish):
            worker.start()
            self.assertTrue(worker.join(1))
        self.assertEqual(worker.failure_code, "renewal_loop_unavailable")
        self.assertIsNone(worker.lease_sequence)
        publish.assert_not_called()
        guard.close.assert_called_once()

    def test_request_timeout_closes_controller_without_publishing(self):
        guard = controller()
        publish = Mock()
        worker = ComposeTestHostWorker(controller=guard, release_requested=threading.Event(),
                                       signal_directory="/private/signal", timeout_seconds=0.05)
        with patch("mosidi_importservice.compose_test_host_worker.publish_test_release", publish):
            worker.start()
            self.assertTrue(worker.join(1))
        self.assertEqual(worker.failure_code, "release_request_timeout")
        publish.assert_not_called()
        guard.close.assert_called_once()

    def test_publisher_exception_closes_controller_without_exposing_error(self):
        request = threading.Event()
        request.set()
        guard = controller()
        publish = Mock(side_effect=RuntimeError("private detail must not escape"))
        worker = ComposeTestHostWorker(controller=guard, release_requested=request,
                                       signal_directory="/private/signal", timeout_seconds=1)
        with patch("mosidi_importservice.compose_test_host_worker.publish_test_release", publish):
            worker.start()
            self.assertTrue(worker.join(1))
        self.assertEqual(worker.failure_code, "release_publisher_failed")
        self.assertNotIn("private detail", worker.failure_code)
        publish.assert_called_once()
        guard.close.assert_called_once()

    def test_cancel_aborts_wait_and_closes_controller(self):
        guard = controller()
        worker = ComposeTestHostWorker(controller=guard, release_requested=threading.Event(),
                                       signal_directory="/private/signal", timeout_seconds=2)
        worker.start()
        time.sleep(0.02)
        worker.cancel()
        self.assertTrue(worker.join(1))
        self.assertEqual(worker.failure_code, "release_cancelled")
        guard.close.assert_called_once()

    def test_cancel_closes_before_blocking_publisher_returns_and_never_reports_success(self):
        request = threading.Event()
        request.set()
        close_called = threading.Event()
        publisher_entered = threading.Event()
        unblock_publisher = threading.Event()
        guard = controller(loop_active=True, lease_sequence=9)
        guard.close.side_effect = close_called.set

        def blocking_publisher(*_args, **_kwargs):
            publisher_entered.set()
            self.assertTrue(unblock_publisher.wait(2))
            return TestReleaseResult(9, True)

        worker = ComposeTestHostWorker(controller=guard, release_requested=request,
                                       signal_directory="/private/signal", timeout_seconds=2)
        with patch("mosidi_importservice.compose_test_host_worker.publish_test_release",
                   side_effect=blocking_publisher) as publish:
            worker.start()
            self.assertTrue(publisher_entered.wait(1))
            worker.cancel()
            self.assertTrue(close_called.is_set())
            self.assertEqual(worker.failure_code, "release_cancelled")
            unblock_publisher.set()
            self.assertTrue(worker.join(1))
        self.assertIsNone(worker.lease_sequence)
        self.assertEqual(worker.failure_code, "release_cancelled")
        publish.assert_called_once()
        guard.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
