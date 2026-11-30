#!/usr/bin/env python3
"""
Automatiza o T2 (FPPD) no cluster Atlântica. Rodar DENTRO do ssh, no frontend:

    python3 rodar_t2.py            # faz tudo
    python3 rodar_t2.py --status   # só mostra o andamento

O que faz:
  1. Confere que você NÃO está dentro de um salloc (isso consome o limite de 2 jobs).
  2. Prepara o ambiente (lad-go-mpi) e compila sequencial e paralelo.
  3. Submete os jobs de medição, no máximo 2 por vez (limite da sua conta),
     espera terminar e copia cada .out, SEM EDITAR, para ~/saidas.
  4. Pode ser interrompido (Ctrl+C) e rodado de novo: pula o que já terminou.

Dica: rode dentro de `tmux` ou com `nohup python3 rodar_t2.py > log.txt 2>&1 &`
para continuar mesmo se a conexão ssh cair (as medições levam bastante tempo).
"""
import getpass
import glob
import json
import os
import re
import shutil
import subprocess
import sys
import time

HOME = os.path.expanduser("~")
LAD = f"{HOME}/lad-go-mpi"
SEQ = f"{HOME}/sequencial"
PAR = f"{HOME}/paralelo"
SAIDAS = f"{HOME}/saidas"
ESTADO = f"{SAIDAS}/.estado.json"
USER = getpass.getuser()
MAX_FILA = 2          # limite da conta no LAD
POLL = 30             # segundos entre consultas ao squeue

# nome, diretório de execução, argumentos do sbatch, script do job
JOBS = [
    ("lscpu",      PAR, [], "lscpu.job"),
    ("hello",      LAD, ["-N", "2", "-n", "4", "-t", "5", "--exclusive"], "HELLO"),
    ("sequencial", SEQ, [], "sequencial.job"),
    ("par_1x2",    PAR, ["-N", "1", "--ntasks-per-node=2"], "paralelo.job"),
    ("par_1x4",    PAR, ["-N", "1", "--ntasks-per-node=4"], "paralelo.job"),
    ("par_1x6",    PAR, ["-N", "1", "--ntasks-per-node=6"], "paralelo.job"),
    ("par_1x8",    PAR, ["-N", "1", "--ntasks-per-node=8"], "paralelo.job"),
    ("par_2x4",    PAR, ["-N", "2", "--ntasks-per-node=4"], "paralelo.job"),
    ("par_4x2",    PAR, ["-N", "4", "--ntasks-per-node=2"], "paralelo.job"),
    ("par_2x8",    PAR, ["-N", "2", "--ntasks-per-node=8"], "paralelo.job"),
    ("par_4x8",    PAR, ["-N", "4", "--ntasks-per-node=8"], "paralelo.job"),
    ("par_1x16",   PAR, ["-N", "1", "--ntasks-per-node=16"], "paralelo.job"),
    ("par_1x32",   PAR, ["-N", "1", "--ntasks-per-node=16", "--export=ALL,NP=32"], "paralelo.job"),
]

HELLO_JOB = f"""#!/bin/bash
#SBATCH -J hello
#SBATCH --export=ALL
#SBATCH -o %x.%j.out
echo "Job:    $SLURM_JOB_ID"
echo "Nós:    $SLURM_JOB_NODELIST"
mpirun -np 4 {LAD}/bin/01-hello
"""


def sh(cmd, cwd=None, check=True):
    """Roda um comando num bash com o ambiente do lad-go-mpi carregado."""
    full = f"source {LAD}/setup.sh >/dev/null 2>&1; {cmd}"
    r = subprocess.run(["bash", "-c", full], cwd=cwd, capture_output=True, text=True)
    if check and r.returncode != 0:
        print(f"\nERRO ao rodar: {cmd}\n{r.stdout}\n{r.stderr}")
        sys.exit(1)
    return r


def meus_jobs():
    r = subprocess.run(["squeue", "-u", USER, "-h", "-o", "%i|%j|%T"],
                       capture_output=True, text=True)
    return [l.split("|") for l in r.stdout.strip().splitlines() if l.strip()]


def carregar_estado():
    if os.path.exists(ESTADO):
        return json.load(open(ESTADO))
    return {}


def salvar_estado(e):
    os.makedirs(SAIDAS, exist_ok=True)
    json.dump(e, open(ESTADO, "w"), indent=1)


def mostrar_status(estado):
    print("\n=== Andamento ===")
    for nome, *_ in JOBS:
        print(f"  {nome:12s} {estado.get(nome, {}).get('situacao', 'pendente')}")
    print("Fila agora:", meus_jobs() or "vazia")


def preparar():
    print(">> Verificando alocações interativas abertas...")
    abertos = meus_jobs()
    if os.environ.get("SLURM_JOB_ID"):
        sys.exit("Você está DENTRO de um salloc. Digite `exit` e rode de novo.")
    if abertos:
        print("   Jobs já na fila/rodando:", abertos)
        if any(j[1] == "bash" for j in abertos):
            print("   Há salloc esquecido (nome 'bash'). Cancele com:\n"
                  "     scancel " + " ".join(j[0] for j in abertos if j[1] == "bash"))
            sys.exit(1)

    print(">> Ambiente lad-go-mpi...")
    if not os.path.isdir(LAD):
        sh(f"git clone https://github.com/mvneves/lad-go-mpi.git {LAD}")
    if not os.path.exists(f"{LAD}/bin/01-hello"):
        sh("make", cwd=LAD)

    print(">> Compilando sequencial...")
    sh("go build -o sequencial .", cwd=SEQ)

    print(">> Compilando paralelo...")
    sh(f"sed 's/^module .*/module paralelo/' {LAD}/go.mod > go.mod", cwd=PAR)
    sh("go mod tidy", cwd=PAR)
    sh("go build -o paralelo .", cwd=PAR)

    for exe in (f"{SEQ}/sequencial", f"{PAR}/paralelo"):
        if not os.path.exists(exe):
            sys.exit(f"Faltou o executável {exe}")
    print("   OK")


def submeter(nome, cwd, args, script):
    if script == "HELLO":
        script = f"{SAIDAS}/hello.job"
        open(script, "w").write(HELLO_JOB)
    r = sh(f"sbatch {' '.join(args)} {script}", cwd=cwd, check=False)
    m = re.search(r"Submitted batch job (\d+)", r.stdout)
    if not m:
        print(f"   falha ao submeter {nome}: {r.stderr.strip()}")
        return None
    jid = m.group(1)
    if nome not in ("hello",):
        pass
    print(f"   submetido {nome}: job {jid}")
    return jid


def copiar_saida(nome, cwd, jid):
    """Copia <nome>.<jid>.out para ~/saidas, sem alterar o conteúdo."""
    padrao = f"{cwd}/{nome}.{jid}.out"
    for _ in range(10):
        if os.path.exists(padrao):
            break
        time.sleep(3)
    if not os.path.exists(padrao):
        return False
    shutil.copy2(padrao, f"{SAIDAS}/{nome}.{jid}.out")
    return True


def estado_final(jid):
    r = subprocess.run(["sacct", "-j", jid, "-n", "-X", "-o", "State"],
                       capture_output=True, text=True)
    return r.stdout.strip().split()[0] if r.stdout.strip() else "?"


def main():
    os.makedirs(SAIDAS, exist_ok=True)
    estado = carregar_estado()
    if "--status" in sys.argv:
        mostrar_status(estado)
        return

    preparar()

    # copia o hello.out antigo, se existir (saída do 01-hello)
    pendentes = [j for j in JOBS if estado.get(j[0], {}).get("situacao") != "concluido"]
    ativos = {}  # jid -> (nome, cwd)
    # retomada: jobs de uma execução anterior que ainda estão no cluster
    for j in list(pendentes):
        jid = estado.get(j[0], {}).get("jobid")
        if jid and estado[j[0]].get("situacao") == "na fila":
            pendentes.remove(j)
            ativos[jid] = (j[0], j[1])  # se já acabou, é tratado no laço abaixo
    print(f"\n>> {len(pendentes)} jobs a fazer. Limite de {MAX_FILA} na fila.\n")

    try:
        while pendentes or ativos:
            fila = {j[0]: j[2] for j in meus_jobs()}

            # jobs que saíram da fila: terminaram
            for jid in list(ativos):
                if jid not in fila:
                    nome, cwd = ativos.pop(jid)
                    fim = estado_final(jid)
                    ok = copiar_saida(nome, cwd, jid)
                    sit = "concluido" if ok and fim in ("COMPLETED", "?") else f"problema ({fim})"
                    estado[nome] = {"situacao": sit, "jobid": jid}
                    salvar_estado(estado)
                    print(f"   {time.strftime('%H:%M:%S')} {nome} (job {jid}): {fim}"
                          f" -> {'saída copiada' if ok else 'SEM arquivo .out'}")

            # submete enquanto couber
            while pendentes and len(meus_jobs()) < MAX_FILA:
                nome, cwd, args, script = pendentes.pop(0)
                jid = submeter(nome, cwd, args, script)
                if jid is None:
                    pendentes.insert(0, (nome, cwd, args, script))
                    break
                ativos[jid] = (nome, cwd)
                estado[nome] = {"situacao": "na fila", "jobid": jid}
                salvar_estado(estado)

            if pendentes or ativos:
                time.sleep(POLL)
    except KeyboardInterrupt:
        print("\nInterrompido. Os jobs já submetidos continuam no cluster."
              "\nRode de novo depois para copiar as saídas (ou `squeue -u $USER`).")
        sys.exit(130)

    mostrar_status(estado)
    print(f"\nPronto! Arquivos em {SAIDAS}:")
    for f in sorted(glob.glob(f"{SAIDAS}/*.out")):
        print("  ", os.path.basename(f))
    print("\nPara baixar no seu computador (em outro terminal, no seu PC):\n"
          "  scp -r atlantica:saidas .")


if __name__ == "__main__":
    main()
