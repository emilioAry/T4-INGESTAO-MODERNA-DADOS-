# Arquitetura da Solução

## 1. Objetivo

Este documento descreve a arquitetura do pipeline de ingestão desenvolvido para o banco MongoDB `sample_mflix`.

A solução utiliza Databricks como ambiente de processamento e Delta Lake como formato de armazenamento da camada Bronze.

O desenho prioriza a separação entre extração, armazenamento intermediário, processamento e controle, permitindo rastreabilidade e reprocessamento.

## 2. Visão arquitetural

```mermaid
flowchart TD
    A["MongoDB Atlas<br/>sample_mflix"] --> B["MongoReader<br/>PyMongo"]
    B --> C["Landing<br/>Arquivos JSONL"]
    C --> D["MongoIngestion<br/>PySpark"]
    D --> E["Bronze<br/>Delta Lake"]
    D --> F["Control Ingestion Log"]

    G["collections.json"] --> H["Notebook<br/>01_ingestion_landing"]
    H --> B
    H --> D
```

## 3. Componentes

### 3.1 MongoDB Atlas

Origem dos dados do projeto.

Banco utilizado: `sample_mflix`.

Coleções contempladas:

- `movies`
- `comments`
- `users`
- `theaters`
- `sessions`
- `embedded_movies`

A conexão é realizada por meio de credenciais armazenadas no Databricks Secret Scope.

### 3.2 MongoReader

Implementado em `src/mongo_reader.py`.

Responsabilidades:

- Estabelecer a conexão com MongoDB.
- Acessar o banco e as coleções configuradas.
- Aplicar o filtro incremental quando aplicável.
- Realizar a leitura dos documentos em lotes.
- Serializar os documentos em Extended JSON.
- Gravar os arquivos JSONL na Landing.

O cursor do MongoDB é processado em lotes, utilizando `batch_size` e iteração controlada, evitando carregar toda a coleção em memória.

A conexão utiliza o gerenciamento de conexões do `MongoClient`, permitindo o reaproveitamento do pool de conexões.

### 3.3 Landing

A Landing preserva os documentos extraídos da origem antes do processamento pelo Spark.

Localização:

`/Volumes/meu_catalog/landing/files/sample_mflix`

Organização:

```text
sample_mflix/
├── movies/
│   └── <ingestion_id>/
│       └── batch-00001.jsonl
├── comments/
│   └── <ingestion_id>/
│       └── batch-00001.jsonl
├── users/
│   └── <ingestion_id>/
│       └── batch-00001.jsonl
└── ...
```

Cada execução possui um identificador próprio, permitindo localizar os arquivos correspondentes ao processamento.

O formato JSONL mantém um documento por linha.

A serialização em Extended JSON preserva representações de tipos específicos do BSON, evitando perda de informação na etapa de extração.

### 3.4 MongoIngestion

Implementado em `src/mongo_ingestion.py`.

Responsabilidades:

- Coordenar a leitura dos arquivos da Landing.
- Processar os documentos com Spark.
- Adicionar os metadados técnicos de ingestão.
- Gravar os dados em tabelas Delta.
- Registrar os resultados da execução no controle.

A implementação mantém o conteúdo original do documento em `_source_document`, sem aplicar transformações de negócio na camada Bronze.

### 3.5 Bronze

A Bronze representa a primeira camada persistente em formato analítico.

Configuração:

| Propriedade | Valor |
|---|---|
| Catálogo | `meu_catalog` |
| Schema | `bronze` |
| Formato | Delta Lake |
| Estratégia | Append |
| Origem | Landing JSONL |

As tabelas são organizadas por coleção.

O documento original é preservado em `_source_document`, acompanhado de `_source_id` e metadados técnicos.

Metadados de ingestão:

| Campo | Finalidade |
|---|---|
| `_source_id` | Identificação do documento na origem. |
| `_source_document` | Documento original serializado em JSON. |
| `_ingestion_id` | Identificador único da execução. |
| `_ingestion_timestamp` | Data e hora UTC da ingestão. |
| `_source_path` | Caminho do arquivo de origem na Landing. |
| `_load_type` | Tipo de carga executada. |
| `_ingestion_date` | Data da ingestão. |

A camada Bronze não aplica regras de negócio, mantendo a responsabilidade de transformação para camadas posteriores.

### 3.6 Controle de execução

O pipeline mantém uma estrutura de controle de ingestão para registrar o histórico dos processamentos.

A estrutura registra:

| Campo | Descrição |
|---|---|
| `_ingestion_id` | Identificador da execução. |
| `collection_name` | Coleção processada. |
| `load_type` | Tipo de carga. |
| `watermark_initial` | Watermark inicial. |
| `watermark_final` | Watermark final. |
| `records_read` | Quantidade de registros lidos. |
| `records_written` | Quantidade de registros gravados. |
| `start_time` | Início da execução. |
| `end_time` | Fim da execução. |
| `duration_seconds` | Duração em segundos. |
| `status` | Resultado do processamento. |
| `error_message` | Mensagem de erro, quando existente. |

Os status utilizados são:

- `SUCCESS`
- `FAILED`
- `PARTIAL`

O histórico permite acompanhar as execuções e identificar falhas ou divergências operacionais.

## 4. Estratégias de ingestão

### 4.1 Full load

O modo full realiza a leitura integral da coleção configurada.

É utilizado para:

- `movies`
- `users`
- `theaters`
- `sessions`
- `embedded_movies`

### 4.2 Incremental load

O modo incremental é aplicado à coleção `comments`.

Campo de controle:

`date`

O pipeline utiliza a watermark registrada no controle para filtrar os documentos posteriores à última referência temporal processada.

A consulta incremental utiliza o operador `$gt`.

Essa estratégia evita a reingestão de documentos com datas iguais à watermark registrada, mas depende da qualidade e da ordenação temporal do campo utilizado.

Em um cenário produtivo, recomenda-se avaliar watermark composta ou janela de sobreposição com deduplicação para tratar registros atrasados ou empates temporais.

## 5. Estratégias de eficiência

A implementação utiliza as seguintes estratégias:

1. **Leitura em lotes:** processamento controlado do cursor MongoDB, utilizando `batch_size` e iteração por lotes.
2. **Controle de memória:** evita converter a coleção inteira em listas Python ou utilizar `collect()` para trazer grandes volumes ao driver.
3. **Reutilização de conexão:** utilização do `MongoClient` e de seu pool de conexões.
4. **Processamento distribuído:** leitura e processamento dos arquivos da Landing pelo Spark, aproveitando o mecanismo distribuído do Databricks.

A extração MongoDB não implementa paralelismo explícito entre coleções ou particionamento de consultas nesta versão.

## 6. Estratégia de schema drift

Os documentos são preservados como JSON serializado em `_source_document`.

A utilização de Extended JSON permite manter a representação de tipos BSON e reduz a dependência de um schema relacional fixo na extração.

Essa estratégia oferece:

- Preservação da estrutura original.
- Flexibilidade diante de novos campos.
- Menor risco de falhas causadas por inferência de schema.
- Possibilidade de evolução posterior em camadas de transformação.

A interpretação dos atributos de negócio fica para etapas posteriores do processamento analítico.

## 7. Rastreabilidade e reconciliação

Cada execução possui um `_ingestion_id`, utilizado para relacionar os arquivos da Landing, os registros gravados na Bronze e o histórico de controle.

As quantidades lidas e gravadas são registradas por coleção.

Na carga inicial, foi observada correspondência entre os registros lidos e gravados, totalizando 77.119 documentos.

A implementação registra as contagens e os resultados das execuções. A validação integral de qualidade, incluindo registros com `_source_id` nulo, duplicidades por lote e classificação por limiar de divergência, permanece como evolução necessária e não deve ser considerada integralmente comprovada nesta entrega.

## 8. Fluxo de execução

O notebook `notebooks/01_ingestion_landing` coordena o processo:

1. Carrega o arquivo `config/collections.json`.
2. Instancia `MongoReader`.
3. Instancia `MongoIngestion`.
4. Executa a ingestão das coleções configuradas.
5. Registra os resultados.
6. Apresenta os resultados e eventuais falhas.

A configuração é externa ao código de processamento, permitindo alterar coleções, estratégias e destinos sem modificar a lógica principal.

## 9. Evidências de execução

### Execução 1 — Carga inicial

Foram processados 77.119 documentos, com correspondência entre registros lidos e gravados.

### Execução 2 — Reexecução

A segunda execução apresentou:

- Cargas full sem novas gravações.
- Carga incremental de `comments` sem novos documentos.
- Status `SUCCESS` para as seis coleções.
- Zero novos registros gravados.

### Execução incremental com novos documentos

O cenário de inclusão de novos documentos em `comments`, com `date` posterior à watermark, não foi executado. Portanto, não há evidência prática desse terceiro cenário.

## 10. Considerações finais

A arquitetura implementada separa a extração da origem, a persistência intermediária, o processamento distribuído e o armazenamento analítico.

A Landing permite preservar os dados extraídos e facilita o reprocessamento. A Bronze mantém os documentos originais e adiciona metadados técnicos para rastreabilidade.

A solução atende aos cenários demonstrados de carga inicial e reexecução sem novidades, mantendo documentadas as limitações e evoluções necessárias para uma implementação produtiva.