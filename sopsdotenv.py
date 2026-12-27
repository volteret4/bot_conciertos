#!/usr/bin/env python3
"""
Puente SOPS+age para reemplazar python-dotenv.

Uso (sustitución directa de load_dotenv):
    from sops_env import load_sops_env
    load_sops_env()

Equivalente al anterior:
    from sops_env import load_sops_env
    load_sops_env()
"""
import os
import subprocess
from pathlib import Path


def _find_encrypted_env(start: Path) -> Path:
    """Sube directorios desde `start` hasta encontrar .encrypted.env."""
    for directory in [start.resolve(), *start.resolve().parents]:
        candidate = directory / '.encrypted.env'
        if candidate.exists():
            return candidate
    raise FileNotFoundError(
        f"No se encontró .encrypted.env subiendo desde {start}"
    )


def load_sops_env(env_file: str | Path | None = None, override: bool = False) -> None:
    """
    Descifra un archivo .env cifrado con SOPS+age e inyecta las variables en os.environ.

    Args:
        env_file: Ruta al archivo cifrado. Si es None, busca .encrypted.env
                  subiendo desde el directorio de trabajo actual.
        override: Si True, sobreescribe variables ya presentes en os.environ.
    """
    if env_file is None:
        env_path = _find_encrypted_env(Path.cwd())
    else:
        env_path = Path(env_file)
        if not env_path.exists():
            raise FileNotFoundError(f"Archivo cifrado no encontrado: {env_path}")

    result = subprocess.run(
        ['sops', '--decrypt', str(env_path)],
        capture_output=True,
        text=True,
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"Error al descifrar {env_path} con sops:\n{result.stderr.strip()}"
        )

    for line in result.stdout.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        if '=' not in line:
            continue
        key, _, value = line.partition('=')
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
            value = value[1:-1]
        if override or key not in os.environ:
            os.environ[key] = value


def cifrado_de(ruta: str | Path) -> Path:
    """Nombre de la versión cifrada (mismo criterio que env-cifrar):
    .env -> .encrypted.env ; foo.env -> foo.encrypted.env ; .env.X -> .encrypted.X.env"""
    p = Path(ruta)
    n = p.name
    if n == '.env':
        return p.with_name('.encrypted.env')
    if n.startswith('.env.'):
        return p.with_name(f'.encrypted.{n[5:]}.env')
    if n.endswith('.env'):
        return p.with_name(n[:-4] + '.encrypted.env')
    return p.with_name(f'.encrypted{n}.env')


def _parsear(texto: str) -> dict:
    env = {}
    for line in texto.splitlines():
        line = line.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        if line.startswith('export '):
            line = line[7:]
        key, _, value = line.partition('=')
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
            value = value[1:-1]
        env[key.strip()] = value
    return env


def leer_env(ruta: str | Path) -> dict:
    """Devuelve las variables de `ruta` (un .env) sin tocar os.environ.
    Si el .env en claro ya no existe, descifra su versión cifrada con sops."""
    p = Path(ruta)
    if p.exists():
        return _parsear(p.read_text())
    c = cifrado_de(p)
    if not c.exists():
        raise FileNotFoundError(f'No existe {p} ni {c}')
    r = subprocess.run(['sops', '--decrypt', str(c)], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f'Error al descifrar {c} con sops:\n{r.stderr.strip()}')
    return _parsear(r.stdout)


def cargar_env(ruta: str | Path, override: bool = False) -> dict:
    """Como load_dotenv(ruta), pero si el .env en claro no existe usa el cifrado."""
    env = leer_env(ruta)
    for k, v in env.items():
        if override or k not in os.environ:
            os.environ[k] = v
    return env


def buscar_env(inicio: str | Path) -> Path | None:
    """Sube desde el directorio `inicio` hasta el primero con .env o .encrypted.env
    (como find_dotenv de python-dotenv). Devuelve la ruta del .env, exista en claro o no."""
    inicio = Path(inicio).absolute()
    for d in [inicio, *inicio.parents]:
        p = d / '.env'
        if p.is_file() or cifrado_de(p).is_file():
            return p
    return None


def _texto_env(p: Path) -> str | None:
    """Contenido del .env: el claro si está; si no, su cifrado; None si no hay ninguno."""
    if p.is_file():
        return p.read_text(encoding='utf-8')
    c = cifrado_de(p)
    if not c.is_file():
        return None
    r = subprocess.run(['sops', '--decrypt', '--input-type', 'dotenv', '--output-type', 'dotenv', str(c)],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f'Error al descifrar {c} con sops:\n{r.stderr.strip()}')
    return r.stdout


def dotenv_values(dotenv_path: str | Path | None = None, **kw) -> dict:
    """Como dotenv.dotenv_values, pero si no hay .env en claro usa el cifrado."""
    import io
    import dotenv
    if dotenv_path is None:
        dotenv_path = buscar_env(_dir_llamador())
    texto = _texto_env(Path(dotenv_path)) if dotenv_path else None
    return dotenv.dotenv_values(stream=io.StringIO(texto or ''), **kw)


def load_dotenv(dotenv_path: str | Path | None = None, override: bool = False, **kw) -> bool:
    """Sustituto directo de dotenv.load_dotenv (mismo análisis: lo hace python-dotenv), pero si no
    hay .env en claro usa el cifrado. Sin ruta busca, como el original, desde el directorio del
    script que llama hacia arriba. Pensado para:

        try:
            from sopsdotenv import load_dotenv   # .env cifrado con sops (pepecono)
        except ImportError:
            from dotenv import load_dotenv
    """
    import io
    import dotenv
    if dotenv_path is None:
        dotenv_path = buscar_env(_dir_llamador())
    texto = _texto_env(Path(dotenv_path)) if dotenv_path else None
    if texto is None:
        return False
    return dotenv.load_dotenv(stream=io.StringIO(texto), override=override, **kw)


def _dir_llamador() -> Path:
    """Directorio del primer fichero de la pila que no es este módulo (el cwd si es interactivo)."""
    import sys
    f = sys._getframe()
    while f and f.f_code.co_filename == __file__:
        f = f.f_back
    if f is None or not os.path.exists(f.f_code.co_filename):
        return Path.cwd()
    return Path(f.f_code.co_filename).absolute().parent


if __name__ == '__main__':
    before = set(os.environ)
    load_sops_env()
    loaded = {k: os.environ[k] for k in os.environ if k not in before}
    print(f"Variables cargadas ({len(loaded)}):")
    for key in sorted(loaded):
        value = loaded[key]
        masked = value[:4] + '***' if len(value) > 4 else '***'
        print(f"  {key}={masked}")

