# Evidências de Execução

Esta pasta reúne as evidências das execuções do pipeline de ingestão desenvolvido no trabalho final.

## Evidência 1 — Carga inicial

Registrar a primeira execução do pipeline, demonstrando:

- Execução das seis coleções configuradas.
- Quantidade de registros lidos e gravados.
- Status das execuções.
- Total de 77.119 registros processados.

Arquivo sugerido: `01_carga_inicial.png`

## Evidência 2 — Reprocessamento

Registrar a segunda execução do pipeline, demonstrando:

- Execução das coleções em modo full sem novas gravações.
- Execução incremental de `comments` sem novos documentos.
- Quantidade de registros lidos e gravados.
- Status das execuções.

Arquivo sugerido: `02_reprocessamento.png`

## Observação sobre o cenário incremental

O cenário de inclusão de novos documentos na origem e posterior ingestão desses documentos não foi executado.

Consequentemente, não existe evidência experimental desse cenário. Essa limitação está registrada no README e na documentação do projeto.

## Critérios para as evidências

As capturas devem ser obtidas diretamente do Databricks, preferencialmente mostrando os resultados do notebook ou os registros correspondentes da tabela `bronze.control_ingestion_log`.

Não utilizar imagens ilustrativas ou resultados reconstruídos.