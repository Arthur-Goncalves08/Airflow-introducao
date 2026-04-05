from airflow.decorators import dag, task
from airflow.models import Variable
from datetime import datetime,timedelta
import logging

# Argumentos que se aplicam a TODAS as tarefas da DAG
meus_argumentos_padrao = {
    'owner': 'Arthur',
    'retries': 3,                          # Se falhar, tente de novo 3 vezes
    'retry_delay': timedelta(minutes=5),   # Espere 5 minutos entre as tentativas
}
@dag(
    start_date=datetime(2024, 1, 1),
    default_args=meus_argumentos_padrao,
    schedule= "@daily",
    catchup=False,
    tags=['estudo'],
)

def meu_pipeline_vendas():


    @task()
    def extrair_vendas():
        # 🔑 Recuperando a chave do Airflow (sem expor o valor aqui)
        minha_chave = Variable.get("minha_api_key_vendas")
    
        logging.info(f"Conectando à API usando a chave: {minha_chave[:4]}****")
        vendas = {"total_vendas": 1000, "moeda": "BRL"}
        
        # Simulando uma validação
        if vendas["total_vendas"] <= 0:
            logging.error("❌ Erro crítico: Nenhuma venda encontrada!")
            raise ValueError("O valor das vendas não pode ser zero!")
        
        logging.info(f"✅ Extração concluída com sucesso: {vendas}")
        return vendas
    @task()
    def transformar_moeda(dados):
        # Simulando uma transformação (ex: converter para USD)
        print(f"Transformando os dados: {dados}")
        valor_usd = dados["total_vendas"] / 5.0
        return {"total_usd": valor_usd}

    # Estabelecendo a dependência entre elas
    dados_brutos = extrair_vendas()
    dados_transformados = transformar_moeda(dados_brutos)

meu_pipeline_vendas()
