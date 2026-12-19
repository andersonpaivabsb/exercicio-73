from datetime import datetime

import requests
from airflow.sdk import dag, task
from google.cloud import bigquery


TABELA_DESTINO = "exercicio-7.3-ANDERSON-DE-PAIVA-OLIVEIRA"


@dag(dag_id=TABELA_DESTINO, schedule=None, catchup=False)
def pipeline():
    @task
    def extrair():
        url = "https://api.fda.gov/drug/event.json?search=receivedate:%5B20250106+TO+20250112%5D&count=receivedate"
        resposta = requests.get(url, timeout=5)
        resposta.raise_for_status()
        return resposta.json()

    @task
    def transformar(dados):
        linhas = []
        for item in dados["results"]:
            dia = datetime.strptime(item["time"], "%Y%m%d").date().isoformat()
            quantidade = int(item["count"])
            linhas.append({"dia": dia, "quantidade": quantidade})
        return linhas

    @task
    def publicar(linhas):
        client = bigquery.Client(
            project="idp-airflow-lab-2026",
            location="us-central1"
        )
        job_config = bigquery.LoadJobConfig(
            write_disposition="WRITE_TRUNCATE"
        )
        job = client.load_table_from_json(
            linhas, TABELA_DESTINO, job_config=job_config
        )
        job.result()

    dados = extrair()
    linhas = transformar(dados)
    publicar(linhas)


pipeline()
