# Ingestão Moderna de Dados — MongoDB Sample Mflix

## 1. Visão geral

Este projeto implementa um pipeline de ingestão de dados a partir do MongoDB Atlas, utilizando Databricks e Delta Lake.

A solução foi desenvolvida como trabalho final da disciplina **Ingestão Moderna de Dados**, com foco em ingestão parametrizada, processamento incremental, rastreabilidade e organização das camadas de dados.

O pipeline utiliza uma arquitetura intermediária de Landing para preservar os documentos extraídos da origem antes de sua gravação na camada Bronze.

## 2. Arquitetura

O fluxo de ingestão segue as etapas:

1. **MongoDB Atlas:** origem dos dados, utilizando o banco `sample_mflix`.
2. **Landing:** armazenamento dos documentos extraídos em arquivos JSONL.
3. **Bronze:** leitura dos arquivos da Landing e gravação em tabelas Delta.
4. **Controle:** registro das execuções, contagens, duração e status do processamento.

O detalhamento está em [`docs/ARQUITETURA.md`](docs/ARQUITETURA.md).

## 3. Estrutura do projeto

```text
.
├── README.md
├── trabalho_final_ingestao_moderna.md
├── SEND_WORK.md
├── code-samples/
│   └── mongo_reader.py
├── config/
│   └── collections.json
├── docs/
│   ├── ARQUITETURA.md
│   └── SAMPLE_MFLIX.md
├── notebooks/
│   └── 01_ingestion_landing
└── src/
    ├── mongo_reader.py
    └── mongo_ingestion.py
```

### Componentes

| Componente | Responsabilidade |
|---|---|
| `src/mongo_reader.py` | Conexão com MongoDB e extração dos documentos para Landing. |
| `src/mongo_ingestion.py` | Coordenação da ingestão, processamento da Landing e gravação na Bronze. |
| `config/collections.json` | Parâmetros de origem, destino e estratégia de carga por coleção. |
| `notebooks/01_ingestion_landing` | Execução e coordenação do pipeline. |
| `code-samples/` | Códigos de referência fornecidos durante o curso. |

## 4. Configuração

### Ambiente

A execução foi realizada no Databricks, utilizando Unity Catalog e armazenamento Delta.

Dependências e recursos necessários:

- Workspace Databricks com acesso ao Unity Catalog.
- Acesso ao MongoDB Atlas.
- Biblioteca `pymongo`.
- Secret Scope configurado no Databricks para armazenar a URI de conexão.
- Volume Unity Catalog para armazenamento da Landing.

As credenciais não devem ser armazenadas no código-fonte ou nos arquivos de configuração.

### Configuração das coleções

O arquivo `config/collections.json` define o banco de origem, os caminhos de armazenamento e as estratégias de ingestão.

As seis coleções consideradas no projeto são:

| Coleção | Estratégia |
|---|---|
| `movies` | Full |
| `comments` | Incremental |
| `users` | Full |
| `theaters` | Full |
| `sessions` | Full |
| `embedded_movies` | Full |

A coleção `comments` utiliza o campo `date` como referência para o processamento incremental.

## 5. Execução

A execução é realizada pelo notebook:

`notebooks/01_ingestion_landing`

O notebook carrega a configuração externa, instancia os componentes de leitura e ingestão e executa o processamento das coleções configuradas.

O pipeline segue as etapas:

1. Leitura da configuração.
2. Conexão com MongoDB Atlas.
3. Extração dos documentos em lotes.
4. Gravação dos arquivos JSONL na Landing.
5. Leitura dos arquivos no Spark.
6. Gravação das tabelas Delta na Bronze.
7. Registro das informações de execução.

## 6. Estratégias de ingestão

### Full load

Utilizado nas coleções:

- `movies`
- `users`
- `theaters`
- `sessions`
- `embedded_movies`

### Incremental load

Utilizado na coleção `comments`, considerando o campo `date` como watermark.

O processamento utiliza o controle da última referência temporal registrada para selecionar documentos posteriores à watermark.

A implementação atual utiliza comparação estrita (`$gt`) para evitar a reingestão de registros no limite da watermark.

## 7. Landing e Bronze

Os documentos extraídos são armazenados em arquivos JSONL, organizados por coleção e identificador da execução.

O destino da Landing é:

`/Volumes/meu_catalog/landing/files/sample_mflix`

Na camada Bronze, os documentos são armazenados em tabelas Delta no catálogo `meu_catalog`, schema `bronze`.

A estrutura preserva o documento original em formato JSON, evitando perda de informações decorrente de inferência ou transformação prematura do schema.

São adicionados metadados técnicos para identificação da origem e rastreabilidade da ingestão.

## 8. Resultados obtidos

### Primeira execução — carga inicial

A primeira execução processou as seis coleções.

| Coleção | Registros lidos | Registros gravados |
|---|---:|---:|
| `embedded_movies` | 1.500 | 1.500 |
| `sessions` | 1 | 1 |
| `theaters` | 1.564 | 1.564 |
| `users` | 185 | 185 |
| `comments` | 50.330 | 50.330 |
| `movies` | 23.539 | 23.539 |
| **Total** | **77.119** | **77.119** |

A reconciliação entre os registros lidos e gravados apresentou diferença zero.

### Segunda execução — idempotência e incremental sem novidades

Na segunda execução:

- As coleções configuradas para carga full não geraram novas gravações.
- A coleção `comments` não encontrou documentos posteriores à watermark.
- Todas as seis coleções finalizaram com status `SUCCESS`.
- Não foram identificadas novas gravações.

Esse resultado demonstra o comportamento idempotente da execução repetida e o funcionamento do cenário incremental sem novos registros.

### Cenário incremental com novos documentos

O cenário de inclusão de novos documentos na origem, posterior à watermark, não foi executado. Portanto, a ingestão de novos documentos incrementais permanece como cenário pendente de evidência prática.

## 9. Rastreabilidade

O pipeline registra informações técnicas das execuções, incluindo:

- Identificador da execução.
- Coleção processada.
- Tipo de carga.
- Watermark inicial e final.
- Quantidade de registros lidos e gravados.
- Horários de início e término.
- Duração.
- Status da execução.
- Mensagem de erro, quando aplicável.

Os metadados associados aos registros da Bronze permitem identificar a execução e a origem dos arquivos processados.

## 10. Considerações e limitações

A solução foi construída com foco na separação de responsabilidades entre extração, armazenamento intermediário, processamento e controle.

Pontos que devem ser considerados na avaliação:

- O cenário incremental com novos documentos não foi demonstrado.
- A validação completa de qualidade e reconciliação, incluindo duplicidade de `_source_id` e tratamento por limiar de divergência, não deve ser considerada integralmente comprovada.
- O controle incremental utiliza uma watermark temporal simples. Em ambientes de produção, uma estratégia com watermark composta ou janela de sobreposição associada à deduplicação pode oferecer maior robustez.
- A solução preserva os documentos originais em JSON, mantendo flexibilidade diante de variações de schema.

## 11. Segurança

As credenciais de acesso ao MongoDB devem permanecer no Databricks Secret Scope.

Não armazenar senhas, tokens ou strings de conexão em arquivos versionados.

## 12. Tecnologias

- Python
- PyMongo
- Apache Spark / PySpark
- Databricks
- Unity Catalog
- Delta Lake
- MongoDB Atlas
- JSON Lines (JSONL)
- Git / GitHub