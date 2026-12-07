"""Entrada de los jobs en Dataproc: fija DATA_ROOT y corre un módulo como `python -m`.

Dataproc no deja pasar variables de entorno al driver, por eso viajan como argumentos.
Uso (lo arma `make gcp-submit`): gcp.py <DATA_ROOT> <módulo> [args...]
"""
import os
import runpy
import sys

os.environ["DATA_ROOT"], module = sys.argv[1], sys.argv[2]
sys.argv = [module, *sys.argv[3:]]
runpy.run_module(module, run_name="__main__", alter_sys=True)
