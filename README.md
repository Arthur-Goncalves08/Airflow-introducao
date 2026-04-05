# Apache Airflow - Projeto de Introdução

Um projeto profissional de introdução ao **Apache Airflow** utilizando **Astro CLI**, demonstrando boas práticas, padrões de segurança e arquitetura robusta para orquestração de workflows.

## 📋 Visão Geral

Este projeto ilustra como construir pipelines de dados escaláveis e confiáveis utilizando Apache Airflow. Implementa:

- ✅ **TaskFlow API** (`@dag` e `@task`) para definição de DAGs em Python
- ✅ **Tratamento de Erros** e validação de dados
- ✅ **Retries Automáticos** com backoff configurável
- ✅ **Segurança** via Variables e Connections (credenciais protegidas)
- ✅ **Logging Estruturado** para rastreabilidade
- ✅ **Dynamic Task Mapping** para processamento paralelo
- ✅ **Asset-based Scheduling** para dependências entre DAGs

## 🏗️ Estrutura do Projeto

```
.
├── dags/                           # DAGs (pipelines de orquestração)
│   ├── exampledag.py              # Exemplo: ETL com API e task mapping
│   └── meu_primeiro_pipeline.py   # Pipeline com Variables e tratamento de erros
├── include/                        # Arquivos adicionais (utilitários, SQL, etc)
├── plugins/                        # Plugins customizados do Airflow
├── tests/                          # Testes automatizados
│   └── dags/
│       └── test_dag_example.py    # Testes de DAGs
├── airflow_settings.yaml           # Config local: Connections, Variables, Pools
├── Dockerfile                      # Imagem Astro Runtime customizada
├── packages.txt                    # Dependências do OS (apt-get)
├── requirements.txt                # Dependências Python (pip)
└── README.md                       # Você está aqui!
```

## 🚀 Quick Start

### Pré-requisitos

- **Docker & Docker Compose** instalados
- **Astro CLI** instalado ([instruções](https://www.astronomer.io/docs/astro/cli/install-cli))
- **Python 3.9+** (local, para IDE support)

### Iniciar Airflow Localmente

```bash
# Inicia os containers Docker (Postgres, Scheduler, Webserver, API, Triggerer)
astro dev start

# Abre automaticamente a UI em http://localhost:8080
# Login padrão: admin / admin
```

O comando acima inicializa:
- **PostgreSQL**: Banco de dados de metadados do Airflow (porta 5432)
- **Scheduler**: Monitora e dispara tarefas
- **DAG Processor**: Processa e valida DAGs
- **Webserver**: UI do Airflow (http://localhost:8080)
- **Triggerer**: Gerencia tarefas assíncronas

### Parar o Desenvolvimento

```bash
astro dev stop
```

## 📚 DAGs Inclusos

### 1. `exampledag.py` - ETL com API Pública

Demonstra padrões modernos do Airflow:

```python
@dag(
    start_date=datetime(2025, 4, 22),
    schedule="@daily",
    default_args={"owner": "Astro", "retries": 3},
    tags=["example"],
)
def example_astronauts():
    @task(outlets=[Asset("current_astronauts")])
    def get_astronauts():
        # Consumir API externa com tratamento de erros
        ...
    
    @task
    def print_astronaut(astronaut):
        # Tarefa com dynamic task mapping
        ...
```

**Conceitos-chave**:
- TaskFlow API para definição concisa de tasks
- Retries automáticos (3 tentativas)
- Asset-based scheduling para downstream DAGs
- Dynamic task mapping para paralelismo

### 2. `meu_primeiro_pipeline.py` - Pipeline de Vendas

Exemplo de produção com segurança e observabilidade:

```python
@dag(
    start_date=datetime(2024, 1, 1),
    default_args={
        'owner': 'Arthur',
        'retries': 3,
        'retry_delay': timedelta(minutes=5),
    },
    schedule="@daily",
    catchup=False,
)
def meu_pipeline_vendas():
    @task()
    def extrair_vendas():
        # Recuperar credencial de forma segura
        minha_chave = Variable.get("minha_api_key_vendas")
        
        # Validação com tratamento de erros
        if vendas["total_vendas"] <= 0:
            raise ValueError("Valor de vendas inválido")
        
        return vendas
```

**Conceitos-chave**:
- **Variáveis Airflow** para armazenar secrets (sem exposição no código)
- **Retry com delay**: 5 minutos entre tentativas
- **Validação de dados** com exceções tratadas
- **Logging estruturado** para auditoria

## 🔐 Segurança: Variables e Connections

### Configurar Secrets Localmente

Edite `airflow_settings.yaml`:

```yaml
airflow:
  connections:
    - conn_id: "minha_api"
      conn_type: "http"
      conn_host: "api.exemplo.com"
      conn_login: "usuario"
      conn_password: "senha_segura"
  
  variables:
    - variable_name: "minha_api_key_vendas"
      variable_value: "sua_chave_aqui"
```

### Acessar em Código

```python
from airflow.models import Variable
from airflow.hooks.base import BaseHook

# Variável simples
api_key = Variable.get("minha_api_key_vendas")

# Connection completa
conn = BaseHook.get_connection("minha_api")
```

⚠️ **Importante**: `airflow_settings.yaml` é apenas para **desenvolvimento local**. Em produção, use:
- Variáveis do Astronomer ou Kubernetes Secrets
- Secret backends (Vault, AWS Secrets Manager, etc)
- Connections via UI Airflow

## 🛡️ Error Handling e Retries

### Default Args (aplicados a todas as tasks)

```python
default_args = {
    'owner': 'Arthur',
    'retries': 3,                    # Tentar 3 vezes se falhar
    'retry_delay': timedelta(minutes=5),  # Aguardar 5 min entre tentativas
}
```

### Task Logging com Erros

```python
@task()
def minha_tarefa():
    try:
        resultado = fazer_algo()
        logging.info(f"✅ Sucesso: {resultado}")
        return resultado
    except ValueError as e:
        logging.error(f"❌ Validação falhou: {e}")
        raise  # Re-raise para ativar retry
```

## 🧪 Testando DAGs

Execute testes com pytest:

```bash
# Rodar todos os testes
pytest tests/

# Validação de sintaxe das DAGs
astro dev validate
```

Exemplo de teste em `tests/dags/test_dag_example.py`:

```python
def test_dag_loads():
    from dags.exampledag import example_astronauts
    assert example_astronauts() is not None
```

## 📊 Monitorando Execuções

### Webserver UI (http://localhost:8080)

- **DAGs**: Lista de DAGs disponíveis e status
- **Graph View**: Visualizar dependências entre tasks
- **Logs**: Logs em tempo real de cada task
- **Admin → Variables**: Gerenciar secrets
- **Admin → Connections**: Gerenciar conexões

### Logs do Docker

```bash
# Logs do Scheduler
astro dev logs --scheduler

# Logs do Webserver
astro dev logs --webserver

# Seguir logs em tempo real
astro dev logs -f
```

## 🔧 Adicionando Dependências

### Packages Python

Edite `requirements.txt`:

```txt
apache-airflow
requests>=2.28.0
pandas>=1.3.0
boto3>=1.20.0
```

### Packages do Sistema (OS)

Edite `packages.txt`:

```txt
curl
postgresql-client
```

Depois reinicie:

```bash
astro dev restart
```

## 📤 Deploy em Produção

### Astronomer (Recomendado)

```bash
# Criar e fazer push para Deployment
astro deploy

# Especificar deployment customizado
astro deploy --deployment-id <seu_id>
```

### Docker/Kubernetes

Use o `Dockerfile` fornecido como base para build customizado:

```bash
docker build -t meu-airflow:v1 .
docker run -p 8080:8080 meu-airflow:v1
```

## 🎯 Best Practices Implementadas

| Prática | Descrição | Exemplo |
|---------|-----------|---------|
| **TaskFlow API** | Decoradores `@dag` e `@task` em vez de operators legados | `meu_primeiro_pipeline.py` |
| **Retries com Backoff** | Retry automático com delay configurável | `retry_delay=timedelta(minutes=5)` |
| **Error Handling** | Validação clara com exceções | `raise ValueError(...)` com logging |
| **Secrets Management** | Variables e Connections para credenciais | `Variable.get("api_key")` |
| **Logging Estruturado** | Logs em níveis INFO/ERROR para auditoria | `logging.info()` e `logging.error()` |
| **Catchup Control** | Evitar execuções retroativas desnecessárias | `catchup=False` |
| **Asset Scheduling** | Dependências baseadas em assets | `outlets=[Asset("nome")]` |
| **Documentation** | Docstrings nas DAGs e tasks | `doc_md=__doc__` |

## 📖 Recursos e Docs

- [Apache Airflow Docs](https://airflow.apache.org)
- [Astro CLI Documentation](https://www.astronomer.io/docs/astro/cli)
- [Airflow TaskFlow API](https://airflow.apache.org/docs/apache-airflow/stable/tutorial_taskflow_api.html)
- [Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)

## 🐛 Troubleshooting

### Portas já em uso

```bash
# Mudar porta do Webserver
astro dev start --webserver-port 8081
```

### Resetar banco de dados

```bash
astro dev kill
astro dev start
```

### DAGs não aparecem

```bash
# Valor via CLI
astro dev execute dags list

# Ou checar erros de sintaxe
astro dev validate
```

## 📝 Licença

Este projeto é um  material educacional. Consulte o projeto original da Astronomer.

---

**Desenvolvido com ❤️ para aprender Apache Airflow**
