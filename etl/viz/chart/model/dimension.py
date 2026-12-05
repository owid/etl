from collections.abc import Callable
from dataclasses import dataclass
from typing import ClassVar, TypeGuard

from etl.viz.chart.exceptions import DuplicateValuesError, MissingChoiceError
from etl.viz.chart.model.base import MDIMBase, pruned_json


@pruned_json
@dataclass
class DimensionChoice(MDIMBase):
    slug: str
    name: str
    description: str | None = None
    group: str | None = None


@dataclass(frozen=True)
class DimensionPresentationUIType:
    """Control types a dimension can request.

    MDims accept `dropdown`, `dropdown-with-search` and `toggle-buttons` (enforced by
    `schemas/multidim-schema.json`). Explorers accept `dropdown`, `radio` and `checkbox`.
    """

    DROPDOWN: ClassVar[str] = "dropdown"
    # MDim only.
    DROPDOWN_WITH_SEARCH: ClassVar[str] = "dropdown-with-search"
    TOGGLE_BUTTONS: ClassVar[str] = "toggle-buttons"
    # Explorer only.
    CHECKBOX: ClassVar[str] = "checkbox"
    RADIO: ClassVar[str] = "radio"
    TEXT_AREA: ClassVar[str] = "text_area"  # Adding a new type automatically works!

    # Compute the list once at class definition time
    ALL: ClassVar[list[str]] = [
        value for key, value in vars().items() if not key.startswith("__") and isinstance(value, str)
    ]

    @classmethod
    def is_valid(cls, value: str) -> TypeGuard[str]:
        return value in cls.ALL


@pruned_json
@dataclass
class DimensionPresentation(MDIMBase):
    # When omitted, Grapher picks the control of an mdim dimension automatically.
    type: str | None = None
    choice_slug_true: str | None = None
    # MDim only. Explains why the dimension doesn't apply to the views where it's `None`, shown as the
    # tooltip of the disabled control. When omitted, Grapher shows a generic explanation.
    not_applicable_description: str | None = None

    def __post_init__(self):
        if self.type is not None and not DimensionPresentationUIType.is_valid(self.type):
            raise ValueError(f"Invalid type: {self.type}. Accepted values: {DimensionPresentationUIType.ALL}")
        if (self.type == DimensionPresentationUIType.CHECKBOX) and (self.choice_slug_true is None):
            raise ValueError(
                f"`choice_slug_true` slug must be provided for '{DimensionPresentationUIType.CHECKBOX}' type."
            )


@pruned_json
@dataclass
class Dimension(MDIMBase):
    """MDIM/Explorer dimension configuration."""

    slug: str
    name: str
    choices: list[DimensionChoice]
    description: str | None = None
    presentation: DimensionPresentation | None = None

    def __post_init__(self):
        """Validations."""

        # Checks when presentation is checkbox
        if self.ui_type == DimensionPresentationUIType.CHECKBOX:
            assert self.presentation is not None, "Presentation must be provided for 'checkbox' type."

            # Choices must be exactly two
            if (num_choices := len(self.choice_slugs)) != 2:
                raise ValueError(
                    f"Dimension choices for '{DimensionPresentationUIType.CHECKBOX}' must have exactly two choices. Instead, found {num_choices} choices."
                )

            # True slug must be provided, and must be a valid choice
            # assert self.presentation.choice_slug_true is not None
            if self.presentation.choice_slug_true not in self.choice_slugs:
                raise ValueError(f"True slug '{self.presentation.choice_slug_true}' must be one of the choices.")

        # Grapher's admin rejects toggle buttons on a dimension whose choices are grouped.
        if self.ui_type == DimensionPresentationUIType.TOGGLE_BUTTONS and any(c.group for c in self.choices):
            raise ValueError(
                f"Dimension '{self.slug}' uses '{DimensionPresentationUIType.TOGGLE_BUTTONS}', which is not allowed when its choices have groups."
            )

    @property
    def ui_type(self):
        if self.presentation is None or self.presentation.type is None:
            return DimensionPresentationUIType.DROPDOWN
        return self.presentation.type

    @property
    def choice_slugs(self) -> list[str]:
        """Return this dim's choice slugs in declared order.

        Example:

            >>> dim.choice_slugs
            ['female', 'male']
        """
        return [choice.slug for choice in self.choices]

    @property
    def ppt(self):
        return self.presentation

    def sort_choices(self, slug_order: list[str] | Callable):
        """Sort choices based on the given order.

        Args:
        slug_order: List[str] | Callable
            If a list, it must contain all the slugs in the desired order. If a callable, this callable will be applied to the choice slugs to sort them.
        """
        choice_slugs = self.choice_slugs
        if callable(slug_order):
            slug_order_ = slug_order(choice_slugs)
        else:
            slug_order_ = slug_order

        # Make sure all choices are in the given order
        choices_missing = set(choice_slugs) - set(slug_order_)
        if choices_missing:
            raise MissingChoiceError(
                f"All choices for dimension {self.slug} must be in the given order! Missing: {choices_missing}"
            )

        # Create a dictionary to map slugs to their positions for faster sorting
        slug_position = {slug: index for index, slug in enumerate(slug_order_)}

        # Sort based on your desired slug order
        self.choices.sort(key=lambda choice: slug_position.get(choice.slug, float("inf")))

    def validate_choice_names_unique(self):
        """Validate that all choice names are unique."""
        # TODO: Check if (name, group) is unique instead of just name
        names = [choice.name for choice in self.choices]
        if len(names) != len(set(names)):
            raise DuplicateValuesError(f"Dimension choices for '{self.slug}' must have unique names!")

    def validate_choice_slugs_unique(self):
        """Validate that all choice names are unique."""
        slug = [choice.slug for choice in self.choices]
        if len(slug) != len(set(slug)):
            raise DuplicateValuesError(
                f"Dimension choices for '{self.slug}' must have unique names! Review {self.choice_slugs}"
            )
