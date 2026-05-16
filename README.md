# Sistema Multithread para Análise de Dados IoT em C

Sistema desenvolvido em linguagem C utilizando `pthread`, `hash table` e `cJSON` para processamento concorrente de dados IoT provenientes de sensores ambientais.

O projeto realiza:

- Leitura simultânea de múltiplos arquivos JSON
- Remoção de registros duplicados
- Processamento estatístico dos sensores
- Geração assíncrona de logs
- Cálculo de métricas ambientais
- Medição de desempenho utilizando multithreading

---

## Funcionalidades

### Leitura concorrente de arquivos

O sistema utiliza múltiplas threads para ler simultaneamente os arquivos:

- `mqtt_senzemo_cx_bg.json`
- `senzemo_cx_bg.json`

Cada thread é responsável por:

- Abrir o arquivo
- Carregar o conteúdo em memória
- Fazer o parse do JSON utilizando cJSON
- Extrair os dados relevantes
- Identificar duplicatas
- Armazenar apenas registros válidos

---

## Remoção de duplicatas

O sistema utiliza:

- Tabela Hash
- Algoritmo DJB2
- Mutexes por bucket

Isso permite:

- Busca rápida de registros repetidos
- Inserção concorrente segura
- Redução de contenção entre threads

### Critério de duplicidade

Os registros são comparados utilizando o conteúdo do payload.

No arquivo `senzemo_cx_bg.json`, a comparação considera apenas os dados até o campo `"snr"`, ignorando diferenças irrelevantes entre registros.

---

## Processamentos realizados

O sistema calcula:

### Temperatura
- Valor mínimo
- Valor máximo
- Média
- Data/hora dos extremos

### Umidade
- Valor mínimo
- Valor máximo
- Média
- Data/hora dos extremos

### Pressão atmosférica
- Valor mínimo
- Valor máximo
- Média
- Data/hora dos extremos

### Bateria
- Valor inicial
- Valor final
- Consumo total

### LoRa Spreading Factor
Identificação dos SFs utilizados entre SF7 e SF12.

---

## Sistema de Logs

O projeto possui uma thread dedicada exclusivamente ao gerenciamento de logs.

Características:

- Fila circular de mensagens
- Escrita assíncrona em arquivo
- Evita bloqueio das threads principais
- Registro de duplicatas, erros e etapas do processamento

O sistema gera automaticamente o arquivo:

```txt
processamento.log
```

---

## Threads utilizadas

O sistema utiliza 4 threads:

| Thread | Responsabilidade |
|---|---|
| Thread 1 | Leitura do arquivo MQTT |
| Thread 2 | Leitura do arquivo Senzemo |
| Thread 3 | Processamento estatístico |
| Thread 4 | Sistema de logs |

---

## Tecnologias utilizadas

- Linguagem C
- POSIX Threads (`pthread`)
- Biblioteca cJSON
- Estruturas Hash
- Mutexes
- Variáveis de condição

---

## Requisitos

### Linux (Ubuntu/Debian)

Instalar compilador e dependências:

```bash
sudo apt update
sudo apt install build-essential libcjson-dev
```

---

## Como compilar

Compile utilizando:

```bash
gcc -g -o main main.c -pthread -lcjson
```

---

## Como executar

Coloque os arquivos JSON na mesma pasta do executável:

- `mqtt_senzemo_cx_bg.json`
- `senzemo_cx_bg.json`

Depois execute:

```bash
./main
```

---

## Sincronização e Segurança

O projeto utiliza:

- Mutexes
- Variáveis de condição
- Locks por bucket hash

Objetivos:

- Evitar race conditions
- Garantir integridade dos dados
- Permitir acesso concorrente seguro

---

## Desempenho

O uso de múltiplas threads permite:

- Paralelismo na leitura
- Processamento eficiente
- Melhor aproveitamento de CPUs multicore
- Redução do tempo total de execução

---

## Autor

Projeto desenvolvido por Wellinton Sartori.
