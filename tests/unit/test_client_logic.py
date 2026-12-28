"""Unit tests for DuneClient core logic"""

import unittest
from unittest.mock import MagicMock

from dune_client.client import DuneClient
from dune_client.models import ExecutionState
from dune_client.query import QueryBase


class TestRefreshPartialResult(unittest.TestCase):
    """Test _refresh warning for partial results"""

    def _refresh(self, client: DuneClient, state: ExecutionState) -> str:
        client.execute_query = MagicMock(return_value=MagicMock(execution_id="job-123"))
        client.get_execution_status = MagicMock(return_value=MagicMock(state=state))
        return client._refresh(QueryBase(name="test", query_id=123))

    def test_partial_state_warns(self):
        """Test that PARTIAL state returns job_id and logs a warning"""
        client = DuneClient(api_key="test")
        with self.assertLogs(client.logger, "WARNING") as logs:
            job_id = self._refresh(client, ExecutionState.PARTIAL)
        assert job_id == "job-123"
        assert "Partial result set retrieved." in logs.output[0]

    def test_completed_state_does_not_warn(self):
        """Test that COMPLETED state returns job_id without a warning"""
        client = DuneClient(api_key="test")
        with self.assertNoLogs(client.logger, "WARNING"):
            job_id = self._refresh(client, ExecutionState.COMPLETED)
        assert job_id == "job-123"


if __name__ == "__main__":
    unittest.main()
