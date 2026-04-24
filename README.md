# 🇧🇷 Nomes Brasileiros - ETL com PySpark

Projeto de ETL (Extract, Transform, Load) para processar dados de nomes brasileiros por estado e gênero utilizando PySpark.

## 📋 Descrição do Projeto

Este projeto realiza o processamento de dados sobre nomes brasileiros, incluindo:
- **Carregamento** de dados de nomes por estado (UF)
- **Transformação** dos dados (renomeação de colunas, limpeza de valores nulos)
- **Integração** com dados de gênero
- **Criação** de dimensões e IDs para os nomes

## 📁 Estrutura do Projeto

```
nomes_brasileiros/
├── databases/
│   ├── brazil_names_by_uf.csv          # Dados de nomes por estado
│   └── brazil_names_with_gender.csv    # Dados de nomes com informação de gênero
├── ETL/
│   └── main.py                         # Script principal de processamento
├── .venv/                              # Ambiente virtual Python
└── README.md                           # Este arquivo
```

## 🔧 Dependências

O projeto utiliza as seguintes bibliotecas:
- **PySpark** - Framework para processamento distribuído de dados
- **Pandas** - Manipulação de dados (importado no código)


---

## 🚀 Guia de Execução - Comandos Rápidos

### Configuração Inicial do Ambiente

**1. Criar e ativar o ambiente virtual**

```bash
# Criar ambiente virtual
python -m venv .venv

# Ativar ambiente (Linux/Mac)
source .venv/bin/activate

# Ativar ambiente (Windows)
.venv\Scripts\activate
```

**2. Instalar dependências**

```bash
# Instalar PySpark
pip install pyspark

# Instalar Pandas (dentro do ambiente virtual)
pip install pandas
```

### Executar o Projeto

**Opção 1: Script direto na raiz do projeto**

```bash
python ETL/main.py
```

**Opção 2: Sessão interativa PySpark com recarregamento**

```bash
# Ativar ambiente (se ainda não estiver ativo)
source .venv/bin/activate

# Iniciar PySpark
pyspark

# Na sessão do PySpark:
>>> import main
# Seu código será executado

# Para recarregar o arquivo após edições:
>>> import importlib
>>> importlib.reload(main)
```

**Opção 3: Workflow completo com import e reexecução**

```bash
# Ativar ambiente
source .venv/bin/activate

# Iniciar PySpark
pyspark

# No interpretador PySpark:
>>> import importlib
>>> import main          # Importar o módulo
>>> main.run()          # Executar

# Após editar main.py:
>>> importlib.reload(main)
>>> main.run()          # Executar novamente
```

---

## 📝 Funções Implementadas

### `removeNull(df)`
Remove valores nulos do DataFrame preenchendo com 0.

**Parâmetros:**
- `df`: DataFrame PySpark

**Retorna:**
- DataFrame com valores nulos preenchidos

### `changeColumnsNames(df)`
Renomeia as colunas de estados para suas respectivas siglas (ex: "São Paulo" → "SP") e "Brasil" para "Total".

**Parâmetros:**
- `df`: DataFrame PySpark

**Retorna:**
- DataFrame com colunas renomeadas

## 🔄 Fluxo do Processamento

1. **Inicialização**: Cria uma SparkSession local
2. **Carregamento**: Lê os arquivos CSV (`brazil_names_by_uf.csv` e `brazil_names_with_gender.csv`)
3. **Limpeza**: Remove valores nulos
4. **Transformação**: Renomeia colunas de estados para siglas
5. **Validação**: Filtra nomes onde a soma dos estados equals ao total
6. **Integração**: Realiza JOIN entre a tabela de nomes por estado e a tabela de gênero (INNER JOIN)
7. **Dimensão**: Cria tabela de dimensão com IDs únicos para os nomes
8. **Saída**: Exibe os registros processados

## 📊 Dados de Entrada

### brazil_names_by_uf.csv
Contém a frequência de nomes por estado brasileiro (um registro por nome com colunas para cada UF + total)

### brazil_names_with_gender.csv
Contém informações de gênero associadas aos nomes

## 🎯 Próximos Passos (Sugestões)

- Implementar mais transformações e validações
- Adicionar testes unitários
- Exportar os dados processados para formato otimizado (Parquet)
- Documentar mais casos de uso
- Criar pipeline de orquestração (Airflow)

## 📄 Licença

Projeto de estudos e análise de dados brasileiros.
