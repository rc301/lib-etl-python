"""Factory + registry para componentes do módulo ETL.

Objetivo:
- Permitir criação de Config/Job/Reader/Transformer/Writer via nome (string)
- Registro automático via decorators aplicados nas classes
- Lazy import dos módulos padrão (config, job, reader, transformer, writer)

Exemplo:
    from pydataetl.etl.factory import create_reader

    parquet_reader = create_reader("ParquetReader", spark_session=spark)

Notas:
- O registry é populado quando os módulos são importados.
- As funções `create_*` fazem lazy import desses módulos para garantir o registro.
"""

from __future__ import annotations

from dataclasses import dataclass
from importlib import import_module
from typing import (
    Any,
    Callable,
    Dict,
    Generic,
    Mapping,
    MutableMapping,
    Optional,
    Type,
    TypeVar,
)

T = TypeVar("T")


Category = str


_DEFAULT_MODULES: tuple[str, ...] = (
    "pydataetl.etl.config",
    "pydataetl.etl.job",
    "pydataetl.etl.reader",
    "pydataetl.etl.transformer",
    "pydataetl.etl.writer",
)


class RegistryError(RuntimeError):
    pass


@dataclass(frozen=True)
class RegistryEntry(Generic[T]):
    name: str
    cls: Type[T]


_REGISTRIES: dict[Category, dict[str, Type[Any]]] = {
    "config": {},
    "job": {},
    "reader": {},
    "transformer": {},
    "writer": {},
}

_imports_done = False


def _ensure_default_imports() -> None:
    global _imports_done
    if _imports_done:
        return

    # Importa os módulos padrão para que os decorators registrem as classes.
    for module_path in _DEFAULT_MODULES:
        import_module(module_path)

    _imports_done = True


def _normalize_key(key: str) -> str:
    return (key or "").strip()


def register(
    category: Category,
    name: str | None = None,
    *,
    aliases: list[str] | None = None,
) -> Callable[[Type[T]], Type[T]]:
    """Decorator genérico para registrar classes em uma categoria."""

    if category not in _REGISTRIES:
        raise RegistryError(f"Categoria inválida para registry: {category!r}")

    def decorator(cls: Type[T]) -> Type[T]:
        primary_key = _normalize_key(name or cls.__name__)
        if not primary_key:
            raise RegistryError(f"Nome de registro vazio para {cls!r}")

        keys = [primary_key]
        if aliases:
            keys.extend(_normalize_key(a) for a in aliases)

        registry = _REGISTRIES[category]
        for key in keys:
            if not key:
                continue
            existing = registry.get(key)
            if existing is not None and existing is not cls:
                raise RegistryError(
                    f"Registro duplicado em '{category}': {key!r} já aponta para {existing}, tentou registrar {cls}"
                )
            registry[key] = cls
        return cls

    return decorator


def register_config(
    name: str | None = None, *, aliases: list[str] | None = None
) -> Callable[[Type[T]], Type[T]]:
    return register("config", name=name, aliases=aliases)


def register_job(
    name: str | None = None, *, aliases: list[str] | None = None
) -> Callable[[Type[T]], Type[T]]:
    return register("job", name=name, aliases=aliases)


def register_reader(
    name: str | None = None, *, aliases: list[str] | None = None
) -> Callable[[Type[T]], Type[T]]:
    return register("reader", name=name, aliases=aliases)


def register_transformer(
    name: str | None = None, *, aliases: list[str] | None = None
) -> Callable[[Type[T]], Type[T]]:
    return register("transformer", name=name, aliases=aliases)


def register_writer(
    name: str | None = None, *, aliases: list[str] | None = None
) -> Callable[[Type[T]], Type[T]]:
    return register("writer", name=name, aliases=aliases)


def list_registered(category: Category) -> list[str]:
    _ensure_default_imports()
    if category not in _REGISTRIES:
        raise RegistryError(f"Categoria inválida: {category!r}")
    return sorted(_REGISTRIES[category].keys())


def get_registered_class(category: Category, name: str) -> Type[Any]:
    _ensure_default_imports()

    if category not in _REGISTRIES:
        raise RegistryError(f"Categoria inválida: {category!r}")

    key = _normalize_key(name)
    cls = _REGISTRIES[category].get(key)
    if cls is None:
        available = ", ".join(list_registered(category))
        raise RegistryError(
            f"Classe não registrada para categoria '{category}': {name!r}. Disponíveis: [{available}]"
        )
    return cls


def create(category: Category, name: str, *args: Any, **kwargs: Any) -> Any:
    cls = get_registered_class(category, name)
    return cls(*args, **kwargs)


def create_config(name: str, *args: Any, **kwargs: Any) -> Any:
    # create_config = “baixo nível” (construção)
    #
    # Use quando você JÁ TEM os dados finais e só quer instanciar a classe.
    # NÃO faz parsing de argv/env, NÃO aplica precedência e NÃO injeta defaults dinâmicos.
    #
    # Exemplo típico:
    # - testes unitários
    # - código interno que já montou um payload válido
    #
    # Observação importante (Pydantic):
    # algumas configs usam aliases (ex.: LOG_LEVEL) e podem não aceitar population por nome
    # de campo (ex.: log_level) dependendo do model_config.
    return create("config", name, *args, **kwargs)


def load_config(
    name: str,
    *,
    argv: list[str] | None = None,
    env: dict[str, str] | None = None,
    extra_kwargs: dict[str, Any] | None = None,
    **kwargs: Any,
) -> Any:
    """Carrega uma config registrada a partir de múltiplas fontes.

    Diferente de `create_config`, esta função chama o `load()` da classe de config
    (quando disponível), permitindo parsing/precedência e defaults dinâmicos.

    Args:
        name: nome/alias registrado da config (ex.: "standard", "job")
        argv: args no estilo ['--KEY=value', '--KEY', 'value']
        env: dict de variáveis (ex.: os.environ ou args já resolvidos)
        extra_kwargs: kwargs com maior precedência
        **kwargs: kwargs adicionais repassados para o `load()` da config (ex.: default_dt_ref)

    Returns:
        Instância de config.
    """

    # load_config = “alto nível” (carregamento)
    #
    # A intenção aqui é ser o caminho padrão para runtime (Glue/EMR/local), porque permite:
    # - parsing e merge de múltiplas fontes (env/argv/extra_kwargs)
    # - regras de precedência consistentes (ex.: env < argv < extra_kwargs)
    # - defaults dinâmicos (ex.: default_dt_ref quando DT_REF='auto')
    # - compat com aliases/normalização em um único lugar
    #
    # A implementação delega para `cls.load(...)` quando existe.
    # Isso mantém o factory agnóstico do schema: cada config controla como quer carregar.

    cls = get_registered_class("config", name)
    load_fn = getattr(cls, "load", None)
    if callable(load_fn):
        # Caminho feliz: a classe sabe “carregar” a partir de runtime.
        return load_fn(argv=argv, env=env, extra_kwargs=extra_kwargs, **kwargs)

    # Fallback: tenta instanciar diretamente (para configs sem método `load`).
    #
    # Este fallback existe por compatibilidade: permite registrar configs simples
    # que não precisam de parsing/precedência, mas ainda assim podem ser carregadas
    # via factory.
    payload: dict[str, Any] = {}
    if env:
        payload.update(env)
    if extra_kwargs:
        payload.update(extra_kwargs)
    return cls(**payload)


def create_job(name: str, *args: Any, **kwargs: Any) -> Any:
    return create("job", name, *args, **kwargs)


def create_reader(name: str, *args: Any, **kwargs: Any) -> Any:
    return create("reader", name, *args, **kwargs)


def create_transformer(name: str, *args: Any, **kwargs: Any) -> Any:
    return create("transformer", name, *args, **kwargs)


def create_writer(name: str, *args: Any, **kwargs: Any) -> Any:
    return create("writer", name, *args, **kwargs)
