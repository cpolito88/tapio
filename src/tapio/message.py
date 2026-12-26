"""The base class every tapio message must subclass."""

from pydantic import BaseModel, ConfigDict

__all__ = ["Message"]


class Message(BaseModel):
    """Base class for messages: frozen, and re-validated on every delivery.

    Subclassing this rather than `BaseModel` is a real constraint on user
    code, and it is what makes the delivery-time guarantee work. Pydantic
    defaults `revalidate_instances` to `"never"`, so re-validating a plain
    `BaseModel` instance returns it untouched and re-checks no field. A
    library that advertised validation on delivery while inheriting that
    default would be shipping a no-op.

    `frozen=True` is the other half. A message that has been sent is shared
    with its recipient, and changing it afterwards would be a data race that
    no amount of validation could catch.

    A field can have an alias. Re-validating reads a message by its field
    names, so `validate_by_name=True` is set here. Without it, putting one
    message inside another would look for the alias, not find it, and silently
    give the field its default. It also means a message can be built by field
    name as well as by alias.

    Infinity and NaN are written to JSON as `Infinity` and `NaN`. Pydantic's
    default writes both as `null`, which arrives on a peer as a different
    value.

    A validator must accept its own output, because a message is validated
    again from the values it already holds. A `BeforeValidator` that only
    accepts the raw input, a `Json` or `Base64Bytes` field, and
    `use_enum_values` on an enum field do not, so such a message is refused
    when it is sent.

    Example:
        ```python
        class Greet(Message):
            whom: str
            reply_to: ActorRef["Greeted"]
        ```
    """

    model_config = ConfigDict(
        frozen=True,
        revalidate_instances="always",
        validate_by_name=True,
        ser_json_inf_nan="constants",
    )
