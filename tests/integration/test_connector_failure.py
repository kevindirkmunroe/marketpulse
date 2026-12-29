import asyncio
import json

from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

from ingestion.connectors import coinbase
from ingestion.producers.file_sink import FileSink


class ControlledWebSocket:

    def __init__(self, messages):
        self.messages = iter(messages)
        self.messages_consumed = 0
        self.sent_messages = []
        self.entered = False
        self.exited = False
        self.exit_exception = None

    async def __aenter__(self):
        self.entered = True
        return self

    async def __aexit__(
        self,
        exc_type,
        exc_value,
        traceback
    ):
        self.exited = True
        self.exit_exception = exc_type

        return False

    async def send(self, message):
        self.sent_messages.append(
            json.loads(message)
        )

    def __aiter__(self):
        return self

    async def __anext__(self):

        try:
            message = next(self.messages)
        except StopIteration:
            raise StopAsyncIteration

        self.messages_consumed += 1

        return json.dumps(message)


async def main():

    test_run_id = str(uuid4())
    timestamp = datetime.now(timezone.utc).isoformat()

    invalid_trade = {
        "type": "match",
        "product_id": "BTC-USD",
        "trade_id": 987654321,
        "price": "-250.00",
        "size": "0.01",
        "side": "buy",
        "time": timestamp,
        "_test_metadata": {
            "synthetic": True,
            "test_run_id": test_run_id,
            "experiment": "connector_fail_fast"
        }
    }

    sentinel = {
        **invalid_trade,
        "trade_id": 987654322,
        "_test_metadata": {
            "synthetic": True,
            "test_run_id": test_run_id,
            "experiment": "unprocessed_sentinel"
        }
    }

    websocket = ControlledWebSocket([
        invalid_trade,
        sentinel
    ])

    print(f"Test run ID: {test_run_id}")

    with TemporaryDirectory() as directory:

        # Real FileSink, isolated from production captures.
        file_sink = FileSink(directory)

        with (
            patch.object(
                coinbase.websockets,
                "connect",
                return_value=websocket
            ) as connect_mock,
            patch.object(
                coinbase,
                "FileSink",
                return_value=file_sink
            ),
            patch.object(
                file_sink,
                "close",
                wraps=file_sink.close
            ) as close_mock
        ):

            failure = None

            try:
                await coinbase.stream(
                    duration_seconds=30,
                    enable_kafka=True
                )

            except RuntimeError as exc:
                failure = exc

                print("\nExpected failure captured:")
                print(str(exc))

            assert failure is not None

            assert "Message rejected during validation" in (
                str(failure)
            )

            assert "semantic_decimal_out_of_range" in (
                str(failure)
            )

            assert "$.payload.price" in str(failure)

            connect_mock.assert_called_once()
            close_mock.assert_called_once()

        # Verify WebSocket lifecycle.

        assert websocket.entered
        assert websocket.exited

        assert websocket.exit_exception is RuntimeError

        assert websocket.sent_messages == [
            coinbase.SUBSCRIPTION
        ]

        # Verify fail-fast behavior.

        assert websocket.messages_consumed == 1

        print("\nWebSocket lifecycle assertions passed.")
        print("Fail-fast assertion passed.")
        print("FileSink close assertion passed.")

        # Verify raw capture preservation.

        capture_path = file_sink.path

        assert capture_path.exists()

        records = [
            json.loads(line)
            for line in capture_path.read_text(
                encoding="utf-8"
            ).splitlines()
            if line.strip()
        ]

        assert len(records) == 1
        assert records[0]["payload"] == invalid_trade

        print("\nRaw capture assertions passed.")

        # Verify persisted failure summary.

        summary_path = capture_path.with_suffix(
            ".summary.json"
        )

        assert summary_path.exists()

        summary = json.loads(
            summary_path.read_text(encoding="utf-8")
        )

        assert summary["source"] == "coinbase_exchange"
        assert summary["kafka_enabled"] is True
        assert summary["capture_completed"] is False
        assert summary["subscriptions_confirmed"] is False

        assert summary["total_events"] == 1

        kafka = summary["kafka"]

        assert kafka["enqueued"] == 1
        assert kafka["delivered"] == 1
        assert kafka["failed"] == 0
        assert kafka["rejected"] == 0
        assert kafka["pending"] == 0

        assert set(kafka["topics"]) == {
            "market.dlq"
        }

        assert (
            kafka["topics"]["market.dlq"]["delivered"]
            == 1
        )

        print("\nFailure summary assertions passed.")

        print("\n--- VERIFIED FAILURE SUMMARY ---")
        print(json.dumps(summary, indent=2))

    print(f"\nTest run ID: {test_run_id}")
    print("All connector failure assertions passed.")


if __name__ == "__main__":
    asyncio.run(main())
