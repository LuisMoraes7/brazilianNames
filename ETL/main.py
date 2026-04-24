from pandas import col
import pyspark.sql 
from functools import reduce
import pandas as pd

spark = pyspark.sql.SparkSession.builder \
    .appName("etl") \
    .master("local[*]") \
    .getOrCreate()

#inicializando os dataframes a partir dos arquivos csv
df = spark.read.csv("../databases/brazil_names_by_uf.csv", header=True, inferSchema=True)
df_gender = spark.read.csv("../databases/brazil_names_with_gender.csv", header=True, inferSchema=True)

print("----------------------")
print("A tabela inicial:")
df.show(3)
print("----------------------")

#função para ajustar os valores nulos. Eles não existem na tabela, estão vazios. Mudamos para 0 ao invés de vazio.
def removeNull(df):
    # /* Substituindo valores nulos por 0*/
    df = df.na.fill(0)
    return df

#essa função pega os nomes das UFs e os substitui por siglas, além de mudar o nome da coluna "Brasil" para "Total", garantindo maior facilidade na leitura dos dados
def changeColumnsNames(df):
    rename_map = {
    "Brasil": "Total",
    "Acre": "AC",
    "Alagoas": "AL",
    "Amapá": "AP",
    "Amazonas": "AM",
    "Bahia": "BA",
    "Ceará": "CE",
    "Distrito Federal": "DF",
    "Espírito Santo": "ES",
    "Goiás": "GO",
    "Maranhão": "MA",
    "Mato Grosso": "MT",
    "Mato Grosso do Sul": "MS",
    "Minas Gerais": "MG",
    "Paraná": "PR",
    "Paraíba": "PB",
    "Pará": "PA",
    "Pernambuco": "PE",
    "Piauí": "PI",
    "Rio Grande do Norte": "RN",
    "Rio Grande do Sul": "RS",
    "Rio de Janeiro": "RJ",
    "Rondônia": "RO",
    "Roraima": "RR",
    "Santa Catarina": "SC",
    "Sergipe": "SE",
    "São Paulo": "SP",
    "Tocantins": "TO"
}
    # print("Mudando nome de coluna")
    for old_name, new_name in rename_map.items():
        df = df.withColumnRenamed(old_name, new_name)
    return df

#ajustando as tabelas com as funções criadas
df = removeNull(df)
df_gender = removeNull(df_gender)
df = changeColumnsNames(df)


print("----------------------")
print("Tabela após algumas correções. TABELA ESTADOS")
df.show(3)
print("----------------------")
print("TABELA GENEROS")
df_gender.show(3)
print("----------------------")

#------------------------------------
# aqui vai ser formatada a tabela com os nomes que estão com cálculo correto, ou seja, a soma dos estados é igual ao "Total"
#------------------------------------

#Pegando todos os estados da tabela df
cols = [c for c in df.columns if c != "Total" and c != "name"]

#colocando a expressão em string para aplicar no filter
exp_str =  " + ".join(cols)


#Aqui está sendo criado um df que é um filtro do df original, pegando apenas os valores que seguem a regra de negócio (soma dos estados = total, ou seja os dados com informações completas)
print("Filtrando os dados com informações completas")
df = df.filter(pyspark.sql.functions.expr(f"{exp_str} = Total")) 
df.show(3)

#criando tabela dimensao. ela se junta com a tabela df_gender, ou seja, estamos pegando os dados que existem em ambas as tabelas, se um nome está numa tabela e não na outra ele não é interessante para análises BI.
dim_names_df = df.join(df_gender, on="name", how="inner").select("name")

#adicionando o id na tabela dimensão.
dim_names_df = dim_names_df.withColumn("id", pyspark.sql.functions.monotonically_increasing_id())
print("Tabela dimensão com id")
dim_names_df.show(3)

#para ver os nomes ordenados na tabela dimensão
# dim_names_df.orderBy("name").show()


#colocando o id da tabela dimensão nas tabelas fatos por meio do inner join
df = df.join(dim_names_df, on="name", how="inner")
df_gender = df_gender.join(dim_names_df, on="name", how="inner")


print("Comparando em ambas as tabelas")
print("df_states:")
df.filter(df.id == 100).select("id", "name").show()
dim_names_df.filter(dim_names_df.id == 100).show()
print("df_gender:")
df_gender.filter(df_gender.id == 100).select("id", "name").show()


# depois de entender que os dados da tabela dimensão e da tabela fato estão sincronizados, apago a coluna name da tabela fato, já que ela é desnecessária agora
df = df.drop("name")
df_gender = df_gender.drop("name")


print("Tabelas fato após transformações")
df.show(3)
df_gender.show(3)