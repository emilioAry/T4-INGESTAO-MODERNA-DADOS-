# Ingestão Moderna de Dados — Trabalho Final

Projeto desenvolvido para a disciplina **Ingestão Moderna de Dados**, utilizando MongoDB Atlas como fonte e Databricks como plataforma de processamento.

A solução implementa um pipeline de ingestão parametrizado, com suporte aos modos full e incremental, organização em camadas Landing e Bronze, rastreabilidade das execuções e armazenamento em Delta Lake.

## 1. Arquitetura

A arquitetura implementada segue o fluxo:

**MongoDB Atlas → Landing (JSONL) → Bronze (Delta Lake)**

- **Origem:** banco `sample_mflix`, no MongoDB Atlas.
- **Extração:** leitura das coleções por meio do PyMongo.
- **Landing:** armazenamento temporário dos documentos em arquivos JSONL no Volume do Unity Catalog.
- **Bronze:** persistência dos dados em tabelas Delta, preservando o documento original e adicionando metadados técnicos.
- **Controle:** registro das execuções em uma tabela de controle de ingestão.

O detalhamento está disponível em [`docs/ARQUITETURA.md`](docs/ARQUITETURA.md).

## 2. Estrutura do projeto

```text
T4-INGESTAO-MODERNA-DADOS/
├── README.md
├── CONTRIBUICOES.md
├── code-samples/
│   └── create_catalog.sql
├── config/
│   └── collections.json
├── docs/
│   ├── ARQUITETURA.md
│   ├── SAMPLE_MFLIX.md
│   └── evidencias/
│       └── README.md
├── src/
│   ├── mongo_reader.py
│   └── mongo_ingestion.py
└── notebooks/
    └── 01_ingestion_landing.ipynb
```

## 3. Componentes

| Componente | Responsabilidade |
|---|---|
| `src/mongo_reader.py` | Conexão com MongoDB e extração dos documentos para Landing |
| `src/mongo_ingestion.py` | Leitura da Landing, gravação em Bronze e controle das execuções |
| `config/collections.json` | Configuração do banco, destino e coleções |
| `notebooks/01_ingestion_landing.ipynb` | Orquestração do processo de ingestão |
| `code-samples/create_catalog.sql` | Script de apoio à criação da estrutura de catálogo |

## 4. Configuração

As coleções são configuradas externamente em `config/collections.json`, permitindo definir o modo de ingestão e o campo de watermark.

Coleções contempladas:

- `movies`
- `comments`
- `users`
- `theaters`
- `sessions`
- `embedded_movies`

A conexão com o MongoDB utiliza Databricks Secrets. As credenciais não devem ser armazenadas no código-fonte ou no repositório.

## 5. Estratégia de ingestão

### Full

Utilizado nas coleções configuradas para carga completa.

A implementação evita inserir novamente documentos já existentes no destino, utilizando o identificador de origem (`_source_id`) para controle de duplicidade.

### Incremental

Utilizado na coleção `comments`, com o campo `date` como watermark.

O processo consulta o maior watermark registrado em execuções bem-sucedidas e utiliza esse valor como referência para buscar novos documentos.

A condição incremental utiliza comparação estrita (`$gt`), evitando a reprocessamento de registros com o mesmo watermark.

## 6. Rastreabilidade e metadados

Os registros persistidos na camada Bronze recebem metadados técnicos, incluindo:

- `_source_id`: identificador do documento na origem.
- `_ingestion_id`: identificador único da execução.
- `_ingestion_timestamp`: data e hora da ingestão.
- `_source_path`: caminho do arquivo de origem na Landing.
- `_load_type`: modalidade de ingestão.
- `_ingestion_date`: data da ingestão.

As execuções são registradas na tabela de controle `bronze.control_ingestion_log`, contendo informações de contagem, duração, status e eventuais erros.

## 7. Resultados obtidos

### Primeira execução — carga inicial

Foram processados os seguintes volumes:

| Coleção | Registros lidos | Registros gravados |
|---|---:|---:|
| embedded_movies | 1.500 | 1.500 |
| sessions | 1 | 1 |
| theaters | 1.564 | 1.564 |
| users | 185 | 185 |
| comments | 50.330 | 50.330 |
| movies | 23.539 | 23.539 |
| **Total** | **77.119** | **77.119** |

A conferência dos dados na camada Bronze confirmou os mesmos quantitativos da extração, sem divergência no volume total.

### Segunda execução — reprocessamento

Na segunda execução, as coleções em modo full não geraram novas gravações, pois os documentos já estavam presentes no destino.

A coleção `comments`, em modo incremental, não identificou novos documentos para ingestão.

| Coleção | Modo | Registros lidos | Registros gravados |
|---|---|---:|---:|
| embedded_movies | full | 1.500 | 0 |
| sessions | full | 1 | 0 |
| theaters | full | 1.564 | 0 |
| users | full | 185 | 0 |
| comments | incremental | 0 | 0 |
| movies | full | 23.539 | 0 |

As duas execuções demonstram a carga inicial e o comportamento de reprocessamento sem duplicação dos registros já persistidos.

## 8. Considerações e limitações

- O cenário de carga inicial foi executado e conferido.
- O cenário de reprocessamento foi executado, demonstrando o comportamento idempotente.
- O cenário incremental com inclusão de novos documentos na origem não foi executado. Portanto, a atualização do destino a partir de novos documentos não está demonstrada experimentalmente.
- A validação implementada contempla identificadores nulos e duplicidades, mas não representa uma reconciliação integral de qualidade entre origem e destino.
- A implementação utiliza processamento em lotes na extração. Paralelismo explícito na extração e mecanismo de retry/backoff não foram implementados.

## 9. Evidências

As evidências das execuções e dos resultados estão organizadas em [`docs/evidencias/`](docs/evidencias/).

## 10. Tecnologias utilizadas

- MongoDB Atlas
- Python
- PyMongo
- Databricks
- Apache Spark
- Delta Lake
- Unity Catalog
- Git e GitHub