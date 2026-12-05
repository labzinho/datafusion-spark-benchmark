"""Textos das consultas: sql/tpch/qNN.sql (o MESMO texto nos dois motores) e arquivos com várias consultas.

Se o dialeto obrigar, uma versão para o Spark fica em sql/spark/qNN.sql, com um comentário
explicando a diferença. Toda consulta que precisou de override aparece no `bench check`.
"""
from . import config


def _limpa(texto):
    linhas = [l for l in texto.splitlines() if not l.strip().startswith("--")]
    return "\n".join(linhas).strip().rstrip(";").strip()


def tpch(n, motor="datafusion"):
    nome = f"q{int(n):02d}.sql"
    if motor == "spark" and (config.SQL / "spark" / nome).exists():
        return _limpa((config.SQL / "spark" / nome).read_text())
    return _limpa((config.SQL / "tpch" / nome).read_text())


def tem_override(n):
    return (config.SQL / "spark" / f"q{int(n):02d}.sql").exists()


def todas():
    return list(range(1, 23))


def lista(texto):
    """'1,6,18' ou 'q1,q6' ou 'todas' → [1, 6, 18]."""
    if not texto or texto == "todas":
        return todas()
    return [int(x.strip().lstrip("qQ")) for x in texto.split(",") if x.strip()]


def arquivo(path):
    """Arquivo com várias consultas, cada uma precedida de uma linha `-- nome: <nome>`.
    Linhas `-- spark:` logo abaixo do nome trazem uma versão só para o Spark (até a próxima `-- nome:`)."""
    out, nome, buf, alvo = {}, None, {"datafusion": [], "spark": []}, "ambos"

    def fecha():
        if nome:
            comum = "\n".join(buf["datafusion"]).strip().rstrip(";")
            sp = "\n".join(buf["spark"]).strip().rstrip(";")
            out[nome] = {"datafusion": comum, "spark": sp or comum}

    for l in (config.SQL / path).read_text().splitlines():
        s = l.strip()
        if s.startswith("-- nome:"):
            fecha()
            # `-- nome: um_grupo_por_pedido (comentário livre)`: o nome é a primeira palavra
            nome, buf, alvo = s.split(":", 1)[1].split()[0], {"datafusion": [], "spark": []}, "ambos"
        elif s.startswith("-- spark:"):
            alvo = "spark"
        elif s.startswith("--"):
            continue
        elif alvo == "spark":
            buf["spark"].append(l)
        else:
            buf["datafusion"].append(l)
    fecha()
    return out
