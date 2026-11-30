"""Which config dataclass a pipeline class builds its source config from.

A pipeline declares it with the ``config_class`` class attribute. The run, ``saga
validate``, schema generation and ``saga lint`` all have to agree on the answer,
so the offline commands resolve it here rather than each guessing from the
package layout.
"""

from dataclasses import dataclass
from typing import Optional

# A class defining one of these may build its config in its own code, so an
# inherited ``config_class`` is not proof of what it builds.
_OWN_CONFIG_BUILDERS = ("__init__", "_create_api_config")


@dataclass(frozen=True)
class ConfigDeclaration:
    """The ``config_class`` in effect for a pipeline class.

    Attributes:
        config_class: The declared config dataclass.
        declared_by: The class in the pipeline's MRO that declares it.
        builds_own: Whether a class more derived than ``declared_by`` defines
            ``__init__`` or ``_create_api_config``.
    """

    config_class: type
    declared_by: type
    builds_own: bool


def config_declaration(pipeline_cls: type) -> Optional[ConfigDeclaration]:
    """Return the nearest ``config_class`` declaration in *pipeline_cls*'s MRO."""
    builds_own = False
    for cls in pipeline_cls.__mro__:
        declared = cls.__dict__.get("config_class")
        if declared is not None:
            return ConfigDeclaration(declared, cls, builds_own)
        if any(name in cls.__dict__ for name in _OWN_CONFIG_BUILDERS):
            builds_own = True
    return None


def resolve_config_class(
    pipeline_cls: type, discovered: Optional[type]
) -> Optional[type]:
    """Return the config class *pipeline_cls* builds at run time.

    Args:
        pipeline_cls: The resolved pipeline class.
        discovered: The config class found by the caller's ``config.py`` lookup,
            used when the pipeline declares none.

    Returns:
        The declared ``config_class``. ``discovered`` instead when nothing is
        declared or when the pipeline builds its config in its own code, since
        the declaration then says nothing about what it builds.
    """
    declaration = config_declaration(pipeline_cls)
    if declaration is None or declaration.builds_own:
        return discovered
    return declaration.config_class


def undeclared_config_class(
    pipeline_cls: type, discovered: Optional[type]
) -> Optional[type]:
    """Return *discovered* when the pipeline's package defines it but the run never builds it.

    That is the case when ``discovered`` subclasses the ``config_class`` the
    pipeline inherits from outside the package that holds ``discovered``, and
    the pipeline doesn't build its config in its own code. The run then builds
    the inherited class, so the subclass's fields are dropped and its validation
    never runs. A declaration made inside that package is a decision about which
    class to build, whichever class it names.

    Args:
        pipeline_cls: The resolved pipeline class.
        discovered: The config class found by the caller's ``config.py`` lookup.
    """
    declaration = config_declaration(pipeline_cls)
    if declaration is None or discovered is None or declaration.builds_own:
        return None
    if discovered is declaration.config_class or not issubclass(
        discovered, declaration.config_class
    ):
        return None

    package = discovered.__module__.rpartition(".")[0]
    declared_in = declaration.declared_by.__module__
    if declared_in == package or declared_in.startswith(f"{package}."):
        return None
    return discovered
