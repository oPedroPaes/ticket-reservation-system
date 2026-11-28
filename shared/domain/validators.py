from decimal import (
    Context,
    Decimal,
    DivisionByZero,
    InvalidOperation,
    Overflow,
    ROUND_HALF_EVEN,
    localcontext,
)
from typing import Final


MAX_INTEGER: Final[int] = 2_147_483_647

MAX_MONETARY_AMOUNT: Final[Decimal] = Decimal(
    "9999999999.99"
)

MONETARY_SCALE: Final[int] = 2

MONETARY_QUANTUM: Final[Decimal] = Decimal("0.01")

CALCULATION_PRECISION: Final[int] = 22

def _create_calculation_context() -> Context:
    return Context(
        prec=CALCULATION_PRECISION,
        rounding=ROUND_HALF_EVEN,
        Emin=-999999,
        Emax=999999,
        capitals=1,
        clamp=0,
        flags=[],
        traps=[
            InvalidOperation,
            DivisionByZero,
            Overflow,
        ],
    )

class DomainValidationError(ValueError):
    """Raised when a domain value violates a validation rule."""


class MonetaryOverflowError(DomainValidationError):
    """Raised when a monetary amount exceeds the supported range."""

def _validate_positive_integer(
    value: int,
    field_name: str,
) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise DomainValidationError(
            f"{field_name} must be an integer."
        )

    if value < 1:
        raise DomainValidationError(
            f"{field_name} must be greater than zero."
        )

    if value > MAX_INTEGER:
        raise DomainValidationError(
            f"{field_name} must not exceed {MAX_INTEGER}."
        )


def validate_quantity(quantity: int) -> None:
    """Validate the requested ticket quantity."""
    _validate_positive_integer(quantity, "Quantity")


def validate_capacity(capacity: int) -> None:
    """Validate the total capacity of an event."""
    _validate_positive_integer(capacity, "Capacity")


def validate_price(price: Decimal) -> None:
    """Validate a non-negative monetary amount."""
    if not isinstance(price, Decimal):
        raise DomainValidationError(
            "Price must be a Decimal."
        )

    if not price.is_finite():
        raise DomainValidationError(
            "Price must be finite."
        )

    if price < 0:
        raise DomainValidationError(
            "Price must not be negative."
        )

    if price > MAX_MONETARY_AMOUNT:
        raise MonetaryOverflowError(
            "Price exceeds the supported monetary range."
        )

    with localcontext(_create_calculation_context()):
        if price != price.quantize(MONETARY_QUANTUM):
            raise DomainValidationError(
                f"Price must not require more than "
                f"{MONETARY_SCALE} decimal places."
            )


def calculate_total_amount(
    unit_price: Decimal,
    quantity: int,
) -> Decimal:
    """Calculate the reservation total without precision loss."""
    validate_price(unit_price)
    validate_quantity(quantity)

    with localcontext(_create_calculation_context()):
        normalized_price = unit_price.quantize(
            MONETARY_QUANTUM
        )

        total_amount = normalized_price * quantity

        if total_amount > MAX_MONETARY_AMOUNT:
            raise MonetaryOverflowError(
                "Total amount exceeds the supported monetary range."
            )

        if total_amount.is_zero():
            return Decimal("0.00")

        return total_amount.quantize(MONETARY_QUANTUM)