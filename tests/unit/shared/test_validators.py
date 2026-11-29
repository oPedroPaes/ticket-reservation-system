from decimal import (
    ROUND_CEILING,
    ROUND_DOWN,
    ROUND_FLOOR,
    ROUND_HALF_UP,
    ROUND_UP,
    Clamped,
    Context,
    DefaultContext,
    DivisionByZero,
    Decimal,
    FloatOperation,
    Inexact,
    InvalidOperation,
    Overflow,
    Rounded,
    Subnormal,
    getcontext,
    localcontext,
    setcontext,
)
from fractions import Fraction
import random

import pytest
from pydantic import ValidationError

from shared.api.schemas import EventCreate, ReservationCreate
from shared.domain import validators
from shared.domain.validators import (
    DomainValidationError,
    MonetaryOverflowError,
    calculate_total_amount,
    validate_capacity,
    validate_event_pricing,
    validate_price,
    validate_quantity,
)


INTEGER_MAX = 2_147_483_647
PURCHASE_MAX = 100

MONEY_MAX = Decimal("9999999999.99")
MONEY_MAX_CENTS = 999_999_999_999

ALL_SIGNALS = [
    Clamped,
    DivisionByZero,
    Inexact,
    InvalidOperation,
    Overflow,
    Rounded,
    Subnormal,
    FloatOperation,
]


@pytest.fixture(autouse=True)
def isolated_decimal_context():
    with localcontext():
        yield


def context_snapshot(context):
    return (
        context.prec,
        context.rounding,
        context.Emin,
        context.Emax,
        context.capitals,
        context.clamp,
        tuple(sorted(s.__name__ for s, on in context.traps.items() if on)),
        tuple(sorted(s.__name__ for s, on in context.flags.items() if on)),
    )


def cents_to_decimal(cents):
    return Decimal(f"{cents // 100}.{cents % 100:02d}")


def cents_to_text(cents):
    return f"{cents // 100}.{cents % 100:02d}"


INTEGER_VALIDATORS = [
    pytest.param(validate_quantity, id="quantity"),
    pytest.param(validate_capacity, id="capacity"),
]


@pytest.mark.parametrize(
    "validator,value",
    [(validate_quantity, value) for value in (1, 2, 10, 99, 100)]
    + [(validate_capacity, value) for value in (1, 2, 10, 100, 1_000, 65_535, 2_147_483_646, INTEGER_MAX)],
)
def test_integer_validators_accept_valid_values(validator, value):
    assert validator(value) is None


@pytest.mark.parametrize("validator", INTEGER_VALIDATORS)
@pytest.mark.parametrize(
    "value",
    [0, -1, -2, -1_000, -INTEGER_MAX, -INTEGER_MAX - 1, -(2**100)],
)
def test_integer_validators_reject_zero_and_negatives(validator, value):
    with pytest.raises(DomainValidationError):
        validator(value)


@pytest.mark.parametrize("validator", INTEGER_VALIDATORS)
@pytest.mark.parametrize(
    "value",
    [INTEGER_MAX + 1, INTEGER_MAX + 2, 2**32, 2**63 - 1, 2**63, 2**100],
)
def test_integer_validators_reject_integer_overflow(validator, value):
    with pytest.raises(DomainValidationError):
        validator(value)


@pytest.mark.parametrize("validator", INTEGER_VALIDATORS)
@pytest.mark.parametrize(
    "value",
    [
        True,
        False,
        1.0,
        1.5,
        0.0,
        float("nan"),
        float("inf"),
        "1",
        "10",
        "",
        " 1 ",
        None,
        Decimal("1"),
        [1],
        (1,),
        {"value": 1},
        b"1",
        object(),
    ],
)
def test_integer_validators_reject_incompatible_types(validator, value):
    with pytest.raises(DomainValidationError):
        validator(value)


@pytest.mark.parametrize("validator", INTEGER_VALIDATORS)
def test_integer_validators_errors_are_not_monetary_overflow(validator):
    for invalid in (0, -1, INTEGER_MAX + 1, True, "1", None):
        with pytest.raises(DomainValidationError) as exc_info:
            validator(invalid)

        assert not isinstance(exc_info.value, MonetaryOverflowError)

@pytest.mark.parametrize(
    "price",
    [
        Decimal("0"),
        Decimal("0.00"),
        Decimal("0.01"),
        Decimal("0.1"),
        Decimal("1"),
        Decimal("1.5"),
        Decimal("99.9"),
        Decimal("150.00"),
        Decimal("1234567.89"),
        Decimal("9999999999"),
        Decimal("9999999999.9"),
        MONEY_MAX,
    ],
)
def test_validate_price_accepts_valid_values(price):
    assert validate_price(price) is None


@pytest.mark.parametrize(
    "price",
    [
        Decimal("-0"),
        Decimal("-0.00"),
        Decimal("0E+10"),
        Decimal("0E-30"),
        Decimal("-0E-30"),
    ],
)
def test_validate_price_accepts_every_zero_representation(price):
    assert validate_price(price) is None


@pytest.mark.parametrize(
    "price",
    [
        Decimal("1.0"),
        Decimal("1.00"),
        Decimal("1.000"),
        Decimal("1.2300"),
        Decimal("150.0000000000"),
        Decimal("0.0100000000000000000000000000000"),
        Decimal("9999999999.990000000000000000000000"),
        Decimal("1E+2"),
        Decimal("1.5E+1"),
        Decimal("999999999999E-2"),
        Decimal("9.99999999999E+9"),
    ],
)
def test_validate_price_accepts_excess_zeros_without_precision_loss(price):
    assert validate_price(price) is None


@pytest.mark.parametrize(
    "price",
    [
        Decimal("0.001"),
        Decimal("0.005"),
        Decimal("0.009"),
        Decimal("10.001"),
        Decimal("10.999"),
        Decimal("1.005"),
        Decimal("1.2301"),
        Decimal("0.0100000000000000000000000000001"),
        Decimal("1E-3"),
        Decimal("1E-30"),
        Decimal("99.999999999999999999999999"),
    ],
)
def test_validate_price_rejects_precision_loss(price):
    with pytest.raises(DomainValidationError) as exc_info:
        validate_price(price)

    assert not isinstance(exc_info.value, MonetaryOverflowError)


@pytest.mark.parametrize(
    "price",
    [
        Decimal("-0.01"),
        Decimal("-1"),
        Decimal("-150.00"),
        Decimal("-9999999999.99"),
        Decimal("-1E-30"),
        Decimal("-1E+30"),
    ],
)
def test_validate_price_rejects_negative_values(price):
    with pytest.raises(DomainValidationError):
        validate_price(price)


@pytest.mark.parametrize(
    "text",
    [
        "NaN",
        "-NaN",
        "sNaN",
        "-sNaN",
        "NaN123",
        "Infinity",
        "-Infinity",
        "inf",
        "-inf",
    ],
)
def test_validate_price_rejects_non_finite_values(text):
    with pytest.raises(DomainValidationError):
        validate_price(Decimal(text))


@pytest.mark.parametrize(
    "price",
    [
        Decimal("10000000000"),
        Decimal("10000000000.00"),
        Decimal("9999999999.991"),
        Decimal("10000000000.01"),
        Decimal("1E+10"),
        Decimal("1E+30"),
        Decimal("1E+999999"),
        Decimal("99999999999999999999.99"),
    ],
)
def test_validate_price_rejects_values_above_numeric_12_2(price):
    with pytest.raises(MonetaryOverflowError):
        validate_price(price)


@pytest.mark.parametrize(
    "price",
    [
        1,
        0,
        1.0,
        0.0,
        1.5,
        float("nan"),
        float("inf"),
        "1.00",
        "0",
        "",
        None,
        True,
        False,
        Fraction(1, 2),
        [Decimal("1.00")],
        (Decimal("1.00"),),
        b"1.00",
        object(),
    ],
)
def test_validate_price_rejects_incompatible_types(price):
    with pytest.raises(DomainValidationError):
        validate_price(price)


def test_validate_price_does_not_mutate_or_round_its_input():
    price = Decimal("1.2300")

    validate_price(price)

    assert price == Decimal("1.2300")
    assert price.as_tuple() == Decimal("1.2300").as_tuple()


@pytest.mark.parametrize(
    "price,quantity,expected",
    [
        ("0", 1, "0.00"),
        ("0.00", 1, "0.00"),
        ("0.00", 100, "0.00"),
        ("0.01", 1, "0.01"),
        ("0.01", 3, "0.03"),
        ("0.01", 100, "1.00"),
        ("0.10", 3, "0.30"),
        ("0.1", 3, "0.30"),
        ("1", 1, "1.00"),
        ("1.1", 3, "3.30"),
        ("33.33", 3, "99.99"),
        ("99.9", 3, "299.70"),
        ("150.00", 1, "150.00"),
        ("150.00", 2, "300.00"),
        ("150", 2, "300.00"),
        ("19.99", 7, "139.93"),
        ("99999999.99", 100, "9999999999.00"),
        ("1.2300", 2, "2.46"),
        ("1E+2", 3, "300.00"),
        ("999999999999E-2", 1, "9999999999.99"),
    ],
)
def test_calculate_total_amount_is_exact(price, quantity, expected):
    total = calculate_total_amount(Decimal(price), quantity)

    assert isinstance(total, Decimal)
    assert total == Decimal(expected)
    assert str(total) == expected


@pytest.mark.parametrize(
    "price,quantity,expected",
    [
        ("9999999999.99", 1, "9999999999.99"),
        ("4999999999.99", 2, "9999999999.98"),
        ("3333333333.33", 3, "9999999999.99"),
        ("2499999999.99", 4, "9999999999.96"),
        ("101010101.01", 99, "9999999999.99"),
        ("99999999.99", 100, "9999999999.00"),
    ],
)
def test_calculate_total_amount_at_the_monetary_limit(
    price, quantity, expected,
):
    total = calculate_total_amount(Decimal(price), quantity)

    assert str(total) == expected
    assert total <= MONEY_MAX


@pytest.mark.parametrize(
    "price,quantity",
    [
        ("9999999999.99", 2),
        ("9999999999.99", 100),
        ("5000000000.00", 2),
        ("3333333333.34", 3),
        ("3333333333.33", 4),
        ("100000000.00", 100),
        ("101010101.02", 99),
        ("200000000.00", 51),
        ("1000000000.00", 11),
    ],
)
def test_calculate_total_amount_rejects_total_above_limit(price, quantity):
    with pytest.raises(MonetaryOverflowError):
        calculate_total_amount(Decimal(price), quantity)


@pytest.mark.parametrize(
    "price,quantity",
    [
        ("9999999999.99", 2),
        ("5000000000.00", 2),
        ("3333333333.34", 3),
        ("100000000.00", 100),
        ("1000000000.00", 11),
    ],
)
def test_total_overflow_is_a_domain_validation_error(price, quantity):
    with pytest.raises(DomainValidationError):
        calculate_total_amount(Decimal(price), quantity)


@pytest.mark.parametrize(
    "price",
    [
        Decimal("-0.01"),
        Decimal("NaN"),
        Decimal("sNaN"),
        Decimal("Infinity"),
        Decimal("0.001"),
        Decimal("10000000000.00"),
        1,
        1.0,
        "1.00",
        None,
        True,
    ],
)
def test_calculate_total_amount_propagates_price_errors(price):
    with pytest.raises(DomainValidationError):
        calculate_total_amount(price, 1)


def test_calculate_total_amount_propagates_price_overflow_class():
    with pytest.raises(MonetaryOverflowError):
        calculate_total_amount(Decimal("10000000000.00"), 1)


@pytest.mark.parametrize(
    "quantity",
    [0, -1, 101, INTEGER_MAX, INTEGER_MAX + 1, 2**100, True, False, 1.0, 1.5, "1", None],
)
def test_calculate_total_amount_propagates_quantity_errors(quantity):
    with pytest.raises(DomainValidationError):
        calculate_total_amount(Decimal("10.00"), quantity)


@pytest.mark.parametrize(
    "price,quantity",
    [
        ("0", 1),
        ("0.01", 1),
        ("1", 1),
        ("1.5", 2),
        ("150.00", 3),
        ("9999999999.99", 1),
        ("1.2300", 1),
    ],
)
def test_calculate_total_amount_returns_exactly_two_decimal_places(
    price, quantity,
):
    total = calculate_total_amount(Decimal(price), quantity)

    assert total.as_tuple().exponent == -2
    assert len(str(total).split(".")[1]) == 2
    assert "E" not in str(total).upper()


@pytest.mark.parametrize(
    "price",
    [
        Decimal("0"),
        Decimal("0.00"),
        Decimal("-0"),
        Decimal("-0.00"),
        Decimal("0E+10"),
        Decimal("0E-30"),
        Decimal("-0E-30"),
    ],
)
@pytest.mark.parametrize("quantity", [1, 7, 100])
def test_calculate_total_amount_normalizes_negative_zero(price, quantity):
    total = calculate_total_amount(price, quantity)

    assert str(total) == "0.00"
    assert not total.is_signed()
    assert total.as_tuple().exponent == -2


def test_calculate_total_amount_matches_integer_oracle_on_random_samples():
    rng = random.Random(20261128)

    for _ in range(2_000):
        cents = rng.choice(
            [
                rng.randint(0, 99),
                rng.randint(0, 100_000),
                rng.randint(0, MONEY_MAX_CENTS),
            ]
        )
        quantity = rng.choice(
            [
                rng.randint(1, 10),
                rng.randint(1, 99),
                rng.randint(1, PURCHASE_MAX),
                max(1, min(PURCHASE_MAX, MONEY_MAX_CENTS // max(cents, 1))),
                max(1, min(PURCHASE_MAX, MONEY_MAX_CENTS // max(cents, 1) + 1)),
            ]
        )
        price = cents_to_decimal(cents)
        total_cents = cents * quantity

        if total_cents > MONEY_MAX_CENTS:
            with pytest.raises(MonetaryOverflowError):
                calculate_total_amount(price, quantity)
            continue

        total = calculate_total_amount(price, quantity)

        assert str(total) == cents_to_text(total_cents)
        assert Fraction(str(total)) == Fraction(cents, 100) * quantity


HOSTILE_CONTEXTS = {
    "prec_1": dict(prec=1),
    "prec_2_round_down": dict(prec=2, rounding=ROUND_DOWN),
    "prec_5_round_ceiling": dict(prec=5, rounding=ROUND_CEILING),
    "prec_6_round_floor": dict(prec=6, rounding=ROUND_FLOOR),
    "prec_12_round_up": dict(prec=12, rounding=ROUND_UP),
    "prec_50_half_up": dict(prec=50, rounding=ROUND_HALF_UP),
    "all_traps_prec_3": dict(prec=3, traps=ALL_SIGNALS),
    "all_traps_prec_28": dict(prec=28, traps=ALL_SIGNALS),
    "tiny_exponent_range": dict(prec=3, Emax=3, Emin=-3, traps=ALL_SIGNALS),
    "clamped": dict(prec=4, clamp=1, Emax=10, traps=ALL_SIGNALS),
}

CONTEXT_CASES = [
    ("0.01", 1, "0.01"),
    ("0.10", 3, "0.30"),
    ("33.33", 3, "99.99"),
    ("150.00", 2, "300.00"),
    ("99999999.99", 100, "9999999999.00"),
    ("0.01", 100, "1.00"),
    ("3333333333.33", 3, "9999999999.99"),
    ("9999999999.99", 1, "9999999999.99"),
    ("1.2300", 2, "2.46"),
    ("0", 5, "0.00"),
]


@pytest.mark.parametrize("settings", HOSTILE_CONTEXTS.values(), ids=HOSTILE_CONTEXTS)
@pytest.mark.parametrize("price,quantity,expected", CONTEXT_CASES)
def test_total_does_not_depend_on_the_global_decimal_context(
    settings, price, quantity, expected,
):
    price_value = Decimal(price)
    setcontext(Context(**settings))

    total = calculate_total_amount(price_value, quantity)

    assert str(total) == expected


@pytest.mark.parametrize("settings", HOSTILE_CONTEXTS.values(), ids=HOSTILE_CONTEXTS)
def test_validators_do_not_depend_on_the_global_decimal_context(settings):
    valid = [Decimal("0"), Decimal("1.2300"), MONEY_MAX, Decimal("-0")]
    precision_loss = [Decimal("0.001"), Decimal("1.2301"), Decimal("1E-30")]
    overflow = [Decimal("10000000000.00"), Decimal("1E+30")]
    non_finite = [Decimal("NaN"), Decimal("sNaN"), Decimal("-Infinity")]
    negative = [Decimal("-0.01")]

    setcontext(Context(**settings))

    for price in valid:
        assert validate_price(price) is None

    for price in precision_loss + non_finite + negative:
        with pytest.raises(DomainValidationError):
            validate_price(price)

    for price in overflow:
        with pytest.raises(MonetaryOverflowError):
            validate_price(price)


@pytest.mark.parametrize("settings", HOSTILE_CONTEXTS.values(), ids=HOSTILE_CONTEXTS)
def test_calls_preserve_the_caller_decimal_context(settings):
    context = Context(**settings)
    setcontext(context)
    before = context_snapshot(context)

    calculate_total_amount(Decimal("33.33"), 3)
    validate_price(Decimal("1.2300"))
    validate_quantity(1)
    validate_capacity(INTEGER_MAX)

    assert getcontext() is context
    assert context_snapshot(getcontext()) == before


@pytest.mark.parametrize("settings", HOSTILE_CONTEXTS.values(), ids=HOSTILE_CONTEXTS)
def test_failing_calls_preserve_the_caller_decimal_context(settings):
    context = Context(**settings)
    setcontext(context)
    before = context_snapshot(context)

    failing_calls = [
        lambda: validate_price(Decimal("0.001")),
        lambda: validate_price(Decimal("NaN")),
        lambda: validate_price(Decimal("10000000000.00")),
        lambda: calculate_total_amount(Decimal("9999999999.99"), 2),
        lambda: calculate_total_amount(Decimal("1.00"), 0),
    ]

    for call in failing_calls:
        with pytest.raises(DomainValidationError):
            call()

        assert getcontext() is context
        assert context_snapshot(getcontext()) == before


def test_calls_preserve_the_caller_context_inside_localcontext():
    with localcontext(Context(prec=7, rounding=ROUND_DOWN)) as inner:
        before = context_snapshot(inner)

        calculate_total_amount(Decimal("0.07"), 3)

        assert getcontext() is inner
        assert context_snapshot(inner) == before


def test_default_context_flags_are_not_raised_by_calls():
    context = Context(prec=28)
    setcontext(context)
    context.clear_flags()

    calculate_total_amount(Decimal("33.33"), 3)
    validate_price(Decimal("1.2300"))

    assert not any(context.flags.values())

def test_validators_do_not_depend_on_decimal_default_context(monkeypatch):
    monkeypatch.setitem(DefaultContext.traps, Inexact, True)
    monkeypatch.setitem(DefaultContext.traps, Rounded, True)

    assert validate_price(Decimal("1.2300")) is None
    assert str(calculate_total_amount(Decimal("33.33"), 3)) == "99.99"

    with pytest.raises(DomainValidationError):
        validate_price(Decimal("0.001"))


def test_exception_hierarchy():
    assert issubclass(DomainValidationError, ValueError)
    assert issubclass(MonetaryOverflowError, DomainValidationError)
    assert issubclass(MonetaryOverflowError, ValueError)

    assert not issubclass(DomainValidationError, MonetaryOverflowError)
    assert not issubclass(DomainValidationError, ArithmeticError)
    assert not issubclass(MonetaryOverflowError, ArithmeticError)
    assert not issubclass(DomainValidationError, InvalidOperation)


def test_exceptions_are_distinct_and_instantiable_with_a_message():
    assert DomainValidationError is not MonetaryOverflowError

    domain_error = DomainValidationError("mensagem")
    overflow_error = MonetaryOverflowError("mensagem")

    assert str(domain_error) == "mensagem"
    assert str(overflow_error) == "mensagem"
    assert isinstance(overflow_error, DomainValidationError)
    assert not isinstance(domain_error, MonetaryOverflowError)


def test_overflow_can_be_told_apart_from_other_validation_errors():
    with pytest.raises(DomainValidationError) as overflow:
        validate_price(Decimal("10000000000.00"))

    with pytest.raises(DomainValidationError) as other:
        validate_price(Decimal("-1"))

    assert isinstance(overflow.value, MonetaryOverflowError)
    assert not isinstance(other.value, MonetaryOverflowError)


@pytest.mark.parametrize(
    "call",
    [
        lambda: validate_quantity(0),
        lambda: validate_capacity("1"),
        lambda: validate_price(Decimal("NaN")),
        lambda: validate_price(Decimal("10000000000.00")),
        lambda: calculate_total_amount(Decimal("9999999999.99"), 2),
    ],
)
def test_raised_errors_carry_a_non_empty_message(call):
    with pytest.raises(DomainValidationError) as exc_info:
        call()

    assert str(exc_info.value).strip()


VALID_EVENT = {
    "name": "Festival",
    "description": "Evento de teste",
    "event_date": "2027-06-15T20:00:00Z",
    "capacity": 1,
    "price": "0.00",
}

VALID_EVENT_ID = "e175663b-321a-45e2-8b32-fdbbc4271794"


def schema_accepts_capacity(value):
    try:
        EventCreate.model_validate({**VALID_EVENT, "capacity": value})
    except ValidationError:
        return False

    return True


def schema_accepts_quantity(value):
    try:
        ReservationCreate.model_validate(
            {"event_id": VALID_EVENT_ID, "quantity": value}
        )
    except ValidationError:
        return False

    return True


def schema_accepts_price(text):
    try:
        EventCreate.model_validate({**VALID_EVENT, "price": text})
    except ValidationError:
        return False

    return True


def domain_accepts(validator, value):
    try:
        validator(value)
    except DomainValidationError:
        return False

    return True


def test_domain_constants_match_the_reference_limits():
    assert validators.MAX_INTEGER == INTEGER_MAX
    assert validators.MAX_CAPACITY == INTEGER_MAX
    assert validators.MAX_PURCHASE_QUANTITY == PURCHASE_MAX
    assert validators.MAX_MONETARY_AMOUNT == MONEY_MAX
    assert validators.MONETARY_SCALE == 2
    assert validators.MONETARY_QUANTUM == Decimal("0.01")


def test_domain_constants_match_the_http_schema_constants():
    from shared.api import schemas

    assert validators.MAX_INTEGER == schemas.MAX_INTEGER
    assert validators.MAX_CAPACITY == schemas.MAX_CAPACITY
    assert validators.MAX_PURCHASE_QUANTITY == schemas.MAX_PURCHASE_QUANTITY


@pytest.mark.parametrize(
    "value",
    [
        -1,
        0,
        1,
        2,
        99,
        100,
        101,
        1_000,
        INTEGER_MAX - 1,
        INTEGER_MAX,
        INTEGER_MAX + 1,
        2**63,
    ],
)
def test_integer_limits_agree_between_domain_and_schemas(value):
    assert domain_accepts(validate_capacity, value) == (
        schema_accepts_capacity(value)
    )
    assert domain_accepts(validate_quantity, value) == (
        schema_accepts_quantity(value)
    )


@pytest.mark.parametrize(
    "value",
    [True, False, 1.0, 1.5, "1", None],
)
def test_integer_type_rules_agree_between_domain_and_schemas(value):
    assert domain_accepts(validate_capacity, value) is False
    assert schema_accepts_capacity(value) is False
    assert domain_accepts(validate_quantity, value) is False
    assert schema_accepts_quantity(value) is False


@pytest.mark.parametrize(
    "text",
    [
        "0",
        "0.00",
        "0.01",
        "99.9",
        "150.00",
        "9999999999",
        "9999999999.98",
        "9999999999.99",
        "10000000000",
        "10000000000.00",
        "10000000000.01",
        "99999999999.99",
        "-0.01",
        "-1",
    ],
)
def test_monetary_limits_agree_between_domain_and_schemas(text):
    assert domain_accepts(validate_price, Decimal(text)) == (
        schema_accepts_price(text)
    )


def test_the_largest_accepted_price_is_the_same_in_both_layers():
    assert domain_accepts(validate_price, MONEY_MAX) is True
    assert schema_accepts_price("9999999999.99") is True

    just_above = Decimal("10000000000.00")

    assert domain_accepts(validate_price, just_above) is False
    assert schema_accepts_price("10000000000.00") is False


@pytest.mark.parametrize("quantity", [101, 102, 1000, INTEGER_MAX])
def test_quantity_above_purchase_limit(quantity):
    with pytest.raises(DomainValidationError) as exc_info:
        validate_quantity(quantity)
    assert not isinstance(exc_info.value, MonetaryOverflowError)


@pytest.mark.parametrize("capacity,price", [
    (1, "9999999999.99"),
    (3, "3333333333.33"),
    (99, "101010101.01"),
    (100, "99999999.99"),
    (101, "99999999.99"),
    (INTEGER_MAX, "99999999.99"),
    (INTEGER_MAX, "0.00"),
])
def test_event_pricing_accepts_valid_combinations(capacity, price):
    assert validate_event_pricing(capacity, Decimal(price)) is None


@pytest.mark.parametrize("capacity,price", [
    (2, "5000000000.00"),
    (3, "3333333333.34"),
    (99, "101010101.02"),
    (100, "100000000.00"),
    (101, "100000000.00"),
])
def test_event_pricing_rejects_monetary_overflow(capacity, price):
    with pytest.raises(MonetaryOverflowError):
        validate_event_pricing(capacity, Decimal(price))


@pytest.mark.parametrize("capacity", [0, -1, True, 1.0, "1", INTEGER_MAX + 1])
def test_event_pricing_rejects_invalid_capacity(capacity):
    with pytest.raises(DomainValidationError):
        validate_event_pricing(capacity, Decimal("0.00"))


@pytest.mark.parametrize("price", [Decimal("NaN"), Decimal("Infinity"), Decimal("-0.01"), Decimal("0.001"), "1.00"])
def test_event_pricing_rejects_invalid_price(price):
    with pytest.raises(DomainValidationError):
        validate_event_pricing(1, price)


@pytest.mark.parametrize("settings", HOSTILE_CONTEXTS.values(), ids=HOSTILE_CONTEXTS)
def test_event_pricing_preserves_decimal_context(settings):
    context = Context(**settings)
    setcontext(context)
    before = context_snapshot(context)
    validate_event_pricing(101, Decimal("99999999.99"))
    with pytest.raises(MonetaryOverflowError):
        validate_event_pricing(101, Decimal("100000000.00"))
    assert getcontext() is context
    assert context_snapshot(context) == before
