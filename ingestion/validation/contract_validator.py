import json

from dataclasses import dataclass
from pathlib import Path
import re

from decimal import Decimal, InvalidOperation

from jsonschema import Draft202012Validator, FormatChecker


SCHEMA_ROOT = (
    Path(__file__).resolve().parents[2]
    / "data-lake"
    / "schemas"
    / "v1"
)

DECIMAL_PATTERN = re.compile(
    r"[+-]?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?"
)

@dataclass(frozen=True)
class ValidationIssue:
    code: str
    path: str
    message: str


@dataclass(frozen=True)
class ValidationResult:
    issues: tuple[ValidationIssue, ...] = ()

    @property
    def valid(self) -> bool:
        return not self.issues


class ContractValidator:

    def __init__(self, schema_root: Path = SCHEMA_ROOT):

        self.envelope_validator = self._load_validator(
            schema_root / "envelope.schema.json"
        )

        exchange_root = schema_root / "coinbase_exchange"

        trade_validator = self._load_validator(
            exchange_root / "trade.schema.json"
        )

        self.exchange_validators = {
            "match": trade_validator,
            "last_match": trade_validator,
            "ticker": self._load_validator(
                exchange_root / "ticker.schema.json"
            ),
            "heartbeat": self._load_validator(
                exchange_root / "heartbeat.schema.json"
            ),
            "subscriptions": self._load_validator(
                exchange_root / "subscriptions.schema.json"
            ),
            "error": self._load_validator(
                exchange_root / "error.schema.json"
            )
        }

        advanced_root = schema_root / "coinbase_advanced"

        self.advanced_validators = {
            "l2_data": self._load_validator(
                advanced_root / "level2.schema.json"
            ),
            "heartbeats": self._load_validator(
                advanced_root / "heartbeat.schema.json"
            ),
            "subscriptions": self._load_validator(
                advanced_root / "subscriptions.schema.json"
            ),
            "error": self._load_validator(
                advanced_root / "error.schema.json"
            )
        }

    @staticmethod
    def _load_validator(path: Path):

        with path.open(encoding="utf-8") as f:
            schema = json.load(f)

        Draft202012Validator.check_schema(schema)

        return Draft202012Validator(
            schema,
            format_checker=FormatChecker()
        )

    @staticmethod
    def _validate_schema(
        validator,
        document,
        prefix: str = "$"
    ) -> list[ValidationIssue]:

        issues = []

        for error in validator.iter_errors(document):

            path = prefix

            for part in error.absolute_path:
                if isinstance(part, int):
                    path += f"[{part}]"
                else:
                    path += f".{part}"

            issues.append(
                ValidationIssue(
                    code=f"schema_{error.validator}",
                    path=path,
                    message=error.message
                )
            )

        return issues
    
    @staticmethod
    def _validate_decimal(
        value: str,
        path: str,
        allow_zero: bool = False
    ) -> list[ValidationIssue]:

        try:
            number = Decimal(value)

        except InvalidOperation:
            return [
                ValidationIssue(
                    code="semantic_invalid_decimal",
                    path=path,
                    message="Value is not a valid decimal"
                )
            ]

        if not number.is_finite():
            return [
                ValidationIssue(
                    code="semantic_non_finite_decimal",
                    path=path,
                    message="Decimal must be finite"
                )
            ]

        if not DECIMAL_PATTERN.fullmatch(value):
            return [
                ValidationIssue(
                    code="semantic_invalid_decimal",
                    path=path,
                    message="Unsupported decimal representation"
                )
            ]

        if number < 0 or (
            not allow_zero and number == 0
        ):
            return [
                ValidationIssue(
                    code="semantic_decimal_out_of_range",
                    path=path,
                    message=(
                        "Decimal must be nonnegative"
                        if allow_zero
                        else "Decimal must be positive"
                    )
                )
            ]

        return []

    def _validate_trade_semantics(
        self,
        payload: dict
    ) -> list[ValidationIssue]:

        issues = []

        if type(payload["trade_id"]) is not int:
            issues.append(
                ValidationIssue(
                    code="semantic_integer_representation",
                    path="$.payload.trade_id",
                    message="Trade ID must be an integer"
                )
            )

        for field in ("price", "size"):
            issues.extend(
                self._validate_decimal(
                    value=payload[field],
                    path=f"$.payload.{field}"
                )
            )

        return issues

    def _validate_ticker_semantics(
        self,
        payload: dict
    ) -> list[ValidationIssue]:

        issues = []

        positive_fields = ("price",)

        nonnegative_fields = (
            "open_24h",
            "low_24h",
            "high_24h",
            "best_bid",
            "best_ask",
            "volume_24h",
            "volume_30d",
            "best_bid_size",
            "best_ask_size",
            "last_size"
        )

        for field in positive_fields:
            issues.extend(
                self._validate_decimal(
                    payload[field],
                    f"$.payload.{field}"
                )
            )

        for field in nonnegative_fields:
            if field in payload:
                issues.extend(
                    self._validate_decimal(
                        payload[field],
                        f"$.payload.{field}",
                        allow_zero=True
                    )
                )

        return issues

    def _validate_level2_semantics(
        self,
        payload: dict
    ) -> list[ValidationIssue]:

        issues = []

        for event_index, event in enumerate(payload["events"]):

            for update_index, update in enumerate(event["updates"]):

                path = (
                    f"$.payload.events[{event_index}]"
                    f".updates[{update_index}]"
                )

                issues.extend(
                    self._validate_decimal(
                        update["price_level"],
                        f"{path}.price_level"
                    )
                )

                issues.extend(
                    self._validate_decimal(
                        update["new_quantity"],
                        f"{path}.new_quantity",
                        allow_zero=True
                    )
                )

        return issues

    def validate(self, envelope: dict) -> ValidationResult:

        issues = self._validate_schema(
            self.envelope_validator,
            envelope
        )

        if issues:
            return ValidationResult(tuple(issues))

        if type(envelope["schema_version"]) is not int:
            return ValidationResult((
                ValidationIssue(
                    code="semantic_integer_representation",
                    path="$.schema_version",
                    message="Schema version must be an integer"
                ),
            ))

        source = envelope["source"]
        payload = envelope["payload"]

        if source == "coinbase_exchange":

            event_type = payload.get("type")

            validator = (
                self.exchange_validators.get(event_type)
                if isinstance(event_type, str)
                else None
            )

            if validator is None:
                return ValidationResult((
                    ValidationIssue(
                        code="unsupported_contract",
                        path="$.payload.type",
                        message="No matching Exchange contract"
                    ),
                ))

            issues.extend(
                self._validate_schema(
                    validator,
                    payload,
                    prefix="$.payload"
                )
            )

            if not issues:

                if event_type in ("match", "last_match"):
                    issues.extend(
                        self._validate_trade_semantics(payload)
                    )

                elif event_type == "ticker":
                    issues.extend(
                        self._validate_ticker_semantics(payload)
                    )
                    
        elif source == "coinbase_advanced":

            channel = payload.get("channel")

            if payload.get("type") == "error":
                channel = "error"

            validator = (
                self.advanced_validators.get(channel)
                if isinstance(channel, str)
                else None
            )

            if validator is None:
                return ValidationResult((
                    ValidationIssue(
                        code="unsupported_contract",
                        path="$.payload.channel",
                        message="No matching Advanced Trade contract"
                    ),
                ))

            issues.extend(
                self._validate_schema(
                    validator,
                    payload,
                    prefix="$.payload"
                )
            )

            if not issues and channel == "l2_data":
                issues.extend(
                    self._validate_level2_semantics(payload)
                )

        return ValidationResult(tuple(issues))
