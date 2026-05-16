// ================= BIBLIOTECAS =================
// Bibliotecas utilizadas para manipulação de arquivos, threads, tempo de execução e leitura de JSON.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <cjson/cJSON.h>

// ================= CONSTANTES =================
#define MAX 50000 // Maximo de leituras.
#define HASH_SIZE 131071 // Tamanho da tabela hash utilizada.
#define N_MUTEX 64 // Quantos mutexes serão usados para proteger a tabela hash.
#define LOG_MAX 256 // Tamanho máximo de cada mensagem.
#define LOG_QUEUE_SIZE 150 // Quantidade máxima de logs em fila.

// ================= HASH TABLE =================
// Estrutura utilizada para armazenar chaves únicas e detectar registros duplicados.
typedef struct HashNode {
    char *chave;
    struct HashNode *prox;
} HashNode;

HashNode *hash_table[HASH_SIZE];

// ================= FILA DE LOG =================
// Fila circular utilizada para armazenar mensagens produzidas pelas threads.
typedef struct {
    char mensagens[LOG_QUEUE_SIZE][LOG_MAX];
    int inicio;
    int fim;
    int count;

    pthread_mutex_t mutex;
    pthread_cond_t cond;

    int ativo;
} LogQueue;

LogQueue log_queue = {
    .inicio = 0,
    .fim = 0,
    .count = 0,
    .mutex = PTHREAD_MUTEX_INITIALIZER,
    .cond = PTHREAD_COND_INITIALIZER,
    .ativo = 1
};

// ================= ESTRUTURA DE MEDIÇÃO =================
// Representa uma leitura individual dos sensores.
typedef struct {
    int id;
    char cidade[50];
    char data[50];

    float temperatura;
    float umidade;
    float pressao;
    float bateria;

    int sf;
} Medicao;

// ================= RESULTADOS =================
// Estrutura responsável por armazenar as estatísticas calculadas para cada cidade.
typedef struct {
    float tmax, tmin, mediaT;
    float umax, umin, mediaU;
    float pmax, pmin, mediaP;

    float bat_ini, bat_fim;

    char dtmax[50], dtmin[50];
    char dumax[50], dumin[50];
    char dpmax[50], dpmin[50];

    int countT, countU, countP;

    int sf_usados[10];
} Resultado;

// ================= ESTATÍSTICAS DOS ARQUIVOS =================
// Guarda informações gerais sobre cada arquivo lido.
typedef struct {
    char nome[100];

    int registros_lidos;
    int registros_validos;

    char menor_data[50];
    char maior_data[50];
} EstatisticaArquivo;

// ================= ARGUMENTO DAS THREADS =================
// Utilizado para enviar o nome do arquivo para cada thread de leitura.
typedef struct {
    const char *nome_arquivo;
} ThreadArg;

Medicao medicoes[MAX];
int total = 0;

// ================= ESTATÍSTICAS INICIAIS =================
// Datas extremas utilizadas como referência para encontrar menor e maior período.
EstatisticaArquivo estat_mqtt = {
    .nome = "mqtt_senzemo_cx_bg.json",
    .menor_data = "9999-99-99T99:99:99",
    .maior_data = "0000-00-00T00:00:00"
};

EstatisticaArquivo estat_senzemo = {
    .nome = "senzemo_cx_bg.json",
    .menor_data = "9999-99-99T99:99:99",
    .maior_data = "0000-00-00T00:00:00"
};

Resultado cx, bg;

// ================= SINCRONIZAÇÃO =================
// Mutex utilizados para proteger regiões críticas acessadas simultaneamente pelas threads.
pthread_mutex_t mutex_medicoes = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t bucket_mutex[N_MUTEX];

pthread_mutex_t mutex_leitura = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t cond = PTHREAD_COND_INITIALIZER;

int leitura_finalizada = 0;

// ================= LOG =================
// Adiciona mensagens na fila circular de logs. Caso a fila esteja cheia, sobrescreve a mais antiga.
void log_msg(const char *msg) {

    pthread_mutex_lock(&log_queue.mutex);

    strncpy(log_queue.mensagens[log_queue.fim], msg, LOG_MAX - 1);
    log_queue.mensagens[log_queue.fim][LOG_MAX - 1] = '\0';

    log_queue.fim = (log_queue.fim + 1) % LOG_QUEUE_SIZE;

    if (log_queue.count < LOG_QUEUE_SIZE)
        log_queue.count++;
    else
        log_queue.inicio = (log_queue.inicio + 1) % LOG_QUEUE_SIZE;

    pthread_cond_signal(&log_queue.cond);
    pthread_mutex_unlock(&log_queue.mutex);
}

// ================= THREAD DE LOG =================
// Thread dedicada à gravação assíncrona das mensagens no arquivo processamento.log.
void *thread_log(void *arg) {

    FILE *f = fopen("processamento.log", "a");

    if (!f)
        return NULL;

    while (1) {

        pthread_mutex_lock(&log_queue.mutex);

        while (log_queue.count == 0 && log_queue.ativo)
            pthread_cond_wait(&log_queue.cond, &log_queue.mutex);

        // Finaliza apenas quando não houver mais mensagens pendentes na fila.
        if (!log_queue.ativo && log_queue.count == 0) {
            pthread_mutex_unlock(&log_queue.mutex);
            break;
        }

        char msg[LOG_MAX];

        strncpy(msg, log_queue.mensagens[log_queue.inicio], LOG_MAX);

        log_queue.inicio = (log_queue.inicio + 1) % LOG_QUEUE_SIZE;
        log_queue.count--;

        pthread_mutex_unlock(&log_queue.mutex);
        fprintf(f, "%s\n", msg);
        fflush(f);
    }

    fclose(f);
    return NULL;
}

// ================= ENCERRAMENTO DO LOG =================
// Desativa a thread de log de forma segura.
void stop_log_thread() {

    pthread_mutex_lock(&log_queue.mutex);
    log_queue.ativo = 0;
    pthread_cond_signal(&log_queue.cond);
    pthread_mutex_unlock(&log_queue.mutex);
}

// ================= FORMATAÇÃO DE DATA =================
// Converte datas ISO para o formato brasileiro.
char *formatar_data_ptbr(const char *iso) {

    static char saida[50];
    int ano, mes, dia, hora, min, seg;

    if (sscanf(iso, "%d-%d-%dT%d:%d:%d", &ano, &mes, &dia, &hora, &min, &seg) == 6) {
        sprintf(saida, "%02d/%02d/%04d %02d:%02d:%02d", dia, mes, ano, hora, min, seg);

    } else {
        strcpy(saida, iso);
    }

    return saida;
}

// ================= HASH =================
// Implementação do algoritmo djb2. Que converte uma string em um número inteiro, no qual será usado como posição na tabela hash.
unsigned int hash(const char *str) {

    unsigned int h = 5381;  // Valor escolhido pelo criador do algoritmo porque gera boa distribuição.

    while (*str) {
        h = ((h << 5) + h) + *str;
        str++;
    }

    return h % HASH_SIZE;
}

// ================= VERIFICA DUPLICATAS =================
// Procura a chave na tabela hash. Caso não exista, adiciona uma nova entrada.
int eh_duplicado_str(const char *str, Medicao *m) {

    if (!str)
        return 1;

    unsigned int idx = hash(str);

    // Cada grupo de buckets possui um mutex próprio, reduzindo contenção entre threads.
    pthread_mutex_lock(&bucket_mutex[idx % N_MUTEX]);

    HashNode *atual = hash_table[idx];

    while (atual) {

        if (strcmp(atual->chave, str) == 0) {

            char msg[LOG_MAX];
            snprintf(msg, sizeof(msg), "Duplicata removida - ID: %d", m->id);
            log_msg(msg);

            pthread_mutex_unlock(&bucket_mutex[idx % N_MUTEX]);

            return 1;
        }

        atual = atual->prox;
    }

    // Cria novo nó caso a chave ainda não exista.
    HashNode *novo = malloc(sizeof(HashNode));

    if (!novo) {
        pthread_mutex_unlock(&bucket_mutex[idx % N_MUTEX]);
        return 1;
    }

    novo->chave = malloc(strlen(str) + 1);

    if (!novo->chave) {

        free(novo);

        pthread_mutex_unlock(&bucket_mutex[idx % N_MUTEX]);

        return 1;
    }

    strcpy(novo->chave, str);

    novo->prox = hash_table[idx];
    hash_table[idx] = novo;

    pthread_mutex_unlock(&bucket_mutex[idx % N_MUTEX]);

    return 0;
}

// ================= LEITURA DOS ARQUIVOS =================
// Cada thread realiza a leitura completa de um arquivo, interpreta o JSON e armazena os registros válidos.
void *ler_arquivo_thread(void *arg) {

    ThreadArg *targ = (ThreadArg *)arg;
    const char *nome = targ->nome_arquivo;

    char msg[128];
    snprintf(msg, sizeof(msg), "Iniciando leitura do arquivo %s", nome);
    log_msg(msg);

    EstatisticaArquivo *estat;

    if (strcmp(nome, "mqtt_senzemo_cx_bg.json") == 0){
        estat = &estat_mqtt;
    }else{
        estat = &estat_senzemo;
    }
    FILE *f = fopen(nome, "r");

    if (!f) {
        snprintf(msg, sizeof(msg), "Erro ao abrir arquivo %s", nome);
        log_msg(msg);

        return NULL;
    }

    // O arquivo inteiro é carregado em memória antes do parse do JSON.
    fseek(f, 0, SEEK_END);

    long tamanho = ftell(f);

    rewind(f);

    char *conteudo = malloc(tamanho + 1);

    if (!conteudo) {

        fclose(f);

        log_msg("Erro ao alocar memória para o arquivo");

        return NULL;
    }

    fread(conteudo, 1, tamanho, f);

    conteudo[tamanho] = '\0';

    fclose(f);

    cJSON *root = cJSON_Parse(conteudo);

    if (!root) {

        free(conteudo);

        snprintf(msg, sizeof(msg), "Erro ao parsear JSON do arquivo %s", nome);
        log_msg(msg);

        return NULL;
    }

    int tam = cJSON_GetArraySize(root);

    // Percorre todos os registros do arquivo.
    for (int i = 0; i < tam; i++) {

        estat->registros_lidos++;

        cJSON *item = cJSON_GetArrayItem(root, i);

        const char *item_str = NULL;

        cJSON *payload_str_json =
            cJSON_GetObjectItem(item, "payload");

        if (!payload_str_json)
            payload_str_json =
                cJSON_GetObjectItem(item, "brute_data");

        if (payload_str_json &&
            payload_str_json->valuestring)

            item_str = payload_str_json->valuestring;

        // Inicialização dos valores padrão.
        Medicao m;

        m.temperatura = -999;
        m.umidade = -1;
        m.pressao = -1;
        m.bateria = -1;
        m.sf = -1;
        m.id = -1;

        strcpy(m.data, "0000-00-00T00:00:00");

        // Recupera o ID principal do registro.
        cJSON *id_json = cJSON_GetObjectItem(item, "id");

        if (id_json && cJSON_IsNumber(id_json))
            m.id = id_json->valueint;

        // Caso não exista "id", tenta obter o valor em "payload_id".
        cJSON *pid_json =
            cJSON_GetObjectItem(item, "payload_id");

        if (m.id == -1 && pid_json) {

            if (cJSON_IsNumber(pid_json))
                m.id = pid_json->valueint;

            else if (cJSON_IsString(pid_json))
                m.id = atoi(pid_json->valuestring);
        }

        cJSON *payload = NULL;

        // Alguns registros possuem um JSON interno armazenado como string.
        if (item_str) {

            payload = cJSON_Parse(item_str);

            if (payload && m.id == -1) {

                cJSON *pid = cJSON_GetObjectItem(payload, "payload_id");

                if (pid) {

                    if (cJSON_IsNumber(pid)){
                        m.id = pid->valueint;

                    }else if (cJSON_IsString(pid)){
                        m.id = atoi(pid->valuestring);
                    }
                }
            }
        }

        if (payload) {

            // Identifica a cidade do sensor.
            cJSON *device =
                cJSON_GetObjectItem(payload, "device_name");

            if (device && device->valuestring) {

                if (strstr(device->valuestring, "Caxias")){
                    strcpy(m.cidade, "Caxias do Sul");
                }else{
                    strcpy(m.cidade, "Bento Gonçalves");
                }    
            } else {

                strcpy(m.cidade, "Desconhecida");
            }

            cJSON *data = cJSON_GetObjectItem(payload, "data");

            if (data && cJSON_IsArray(data)) {

                for (int j = 0; j < cJSON_GetArraySize(data); j++) {

                    // Atualiza menor e maior data.
                    if (strcmp(m.data, "0000-00-00T00:00:00") != 0) {

                        if (strcmp(m.data, estat->menor_data) < 0){
                            strcpy(estat->menor_data, m.data);
                        }
                        if (strcmp(m.data, estat->maior_data) > 0){
                            strcpy(estat->maior_data, m.data);
                        }
                    }

                    cJSON *dado = cJSON_GetArrayItem(data, j);
                    cJSON *var = cJSON_GetObjectItem(dado, "variable");
                    cJSON *val = cJSON_GetObjectItem(dado, "value");
                    cJSON *time = cJSON_GetObjectItem(dado, "time");

                    if (!var || !val || !time){
                        continue;
                    }
                    // Associa cada variável ao campo correspondente.
                    if (strcmp(var->valuestring, "temperature") == 0) {
                        m.temperatura = val->valuedouble;
                        strcpy(m.data, time->valuestring);

                    } else if (strcmp(var->valuestring, "humidity") == 0) {
                        m.umidade = val->valuedouble;

                    } else if (strcmp(var->valuestring, "airpressure") == 0) {
                        m.pressao = val->valuedouble;

                    } else if (strcmp(var->valuestring, "batterylevel") == 0) {
                        m.bateria = val->valuedouble;

                    } else if (strcmp(var->valuestring, "lora_spreading_factor") == 0) {
                        m.sf = val->valueint;
                    }
                }
            }

            cJSON_Delete(payload);
        }

        char chave_limitada[5000];
        const char *chave_para_hash = item_str;

        // No arquivo senzemo, a chave é limitada até o campo "snr" para evitar diferenças irrelevantes entre registros.
        if (strcmp(nome, "senzemo_cx_bg.json") == 0 && item_str != NULL) {

            char *snr_pos = strstr(item_str, "\"snr\"");
            if (snr_pos) {

                char *fim = strchr(snr_pos, ',');
                if (!fim){
                    fim = (char *)item_str + strlen(item_str);
                }
                int tamanho_chave = fim - item_str;

                // Proteção contra overflow.
                if (tamanho_chave >= sizeof(chave_limitada)){
                    tamanho_chave = sizeof(chave_limitada) - 1;
                }
                strncpy(chave_limitada, item_str, tamanho_chave);
                chave_limitada[tamanho_chave] = '\0';

                chave_para_hash = chave_limitada;
            }
        }
        // Apenas registros não duplicados são armazenados no vetor principal.
        if (!eh_duplicado_str(chave_para_hash, &m)) {

            estat->registros_validos++;

            pthread_mutex_lock(&mutex_medicoes);

            if (total < MAX)
                medicoes[total++] = m;

            pthread_mutex_unlock(&mutex_medicoes);
        }
    }

    cJSON_Delete(root);
    free(conteudo);

    snprintf(msg, sizeof(msg), "Leitura do arquivo %s finalizada", nome);
    log_msg(msg);

    return NULL;
}

// ================= PROCESSAMENTO =================
// Calcula estatísticas para a cidade informada.
void processar(Resultado *r, char *cidade) {

    r->tmax = -999;
    r->tmin = 999;

    r->umax = -1;
    r->umin = 999;

    r->pmax = -1;
    r->pmin = 999;

    r->countT = r->countU = r->countP = 0;

    float somaT = 0;
    float somaU = 0;
    float somaP = 0;

    strcpy(r->dtmax, "Sem data");
    strcpy(r->dtmin, "Sem data");

    strcpy(r->dumax, "Sem data");
    strcpy(r->dumin, "Sem data");

    strcpy(r->dpmax, "Sem data");
    strcpy(r->dpmin, "Sem data");

    for (int i = 0; i < 10; i++){
        r->sf_usados[i] = 0;
    }
    char menor_data[50] = "9999-99-99T99:99:99";

    char maior_data[50] = "0000-00-00T00:00:00";

    for (int i = 0; i < total; i++) {

        if (strcmp(medicoes[i].cidade, cidade) != 0){
            continue;
        }
        // Verifica dados ausentes ou inválidos.
        char faltando[200] = "";

        if (medicoes[i].temperatura == -999){
            strcat(faltando, "temperatura; ");
        }
        if (medicoes[i].umidade < 0){
            strcat(faltando, "umidade; ");
        }
        if (medicoes[i].pressao < 0){
            strcat(faltando, "pressao; ");
        }
        if (strlen(faltando) > 0) {
            char msg[LOG_MAX];
            snprintf(msg, sizeof(msg), "ID %d ignorado na média de %s ", medicoes[i].id, faltando);
            log_msg(msg);
        }

        // ================= TEMPERATURA =================
        if (medicoes[i].temperatura != -999) {

            if (medicoes[i].temperatura > r->tmax) {
                r->tmax = medicoes[i].temperatura;
                strcpy(r->dtmax, medicoes[i].data);
            }

            if (medicoes[i].temperatura < r->tmin) {
                r->tmin = medicoes[i].temperatura;
                strcpy(r->dtmin, medicoes[i].data);
            }

            somaT += medicoes[i].temperatura;

            r->countT++;
        }

        // ================= UMIDADE =================
        if (medicoes[i].umidade >= 0) {

            if (medicoes[i].umidade > r->umax) {

                r->umax = medicoes[i].umidade;
                strcpy(r->dumax, medicoes[i].data);
            }

            if (medicoes[i].umidade < r->umin) {

                r->umin = medicoes[i].umidade;
                strcpy(r->dumin, medicoes[i].data);
            }

            somaU += medicoes[i].umidade;

            r->countU++;
        }

        // ================= PRESSÃO =================
        if (medicoes[i].pressao >= 0) {

            if (medicoes[i].pressao > r->pmax) {

                r->pmax = medicoes[i].pressao;
                strcpy(r->dpmax, medicoes[i].data);
            }

            if (medicoes[i].pressao < r->pmin) {

                r->pmin = medicoes[i].pressao;
                strcpy(r->dpmin, medicoes[i].data);
            }

            somaP += medicoes[i].pressao;
            r->countP++;
        }

        // ================= BATERIA =================
        if (medicoes[i].bateria >= 0) {

            if (strcmp(medicoes[i].data, menor_data) < 0) {

                strcpy(menor_data, medicoes[i].data);
                r->bat_ini = medicoes[i].bateria;
            }

            if (strcmp(medicoes[i].data, maior_data) > 0) {

                strcpy(maior_data, medicoes[i].data);
                r->bat_fim = medicoes[i].bateria;
            }
        }

        // ================= SPREADING FACTOR =================
        if (medicoes[i].sf >= 7 && medicoes[i].sf <= 12){

            r->sf_usados[medicoes[i].sf - 7 ] = 1;
        }
    }

    // Evita divisão por zero no cálculo das médias.
    r->mediaT = somaT / (r->countT ? r->countT : 1);
    r->mediaU = somaU / (r->countU ? r->countU : 1);
    r->mediaP = somaP / (r->countP ? r->countP : 1);
}

// ================= THREAD DE CÁLCULO =================
// Aguarda o término da leitura para iniciar
// o processamento das estatísticas.
void *thread_calculo(void *arg) {

    pthread_mutex_lock(&mutex_leitura);
    while (!leitura_finalizada){
        pthread_cond_wait(&cond, &mutex_leitura);
    }
    pthread_mutex_unlock(&mutex_leitura);

    log_msg("Iniciando cálculos");

    processar(&cx, "Caxias do Sul");
    processar(&bg, "Bento Gonçalves");

    log_msg("Cálculos finalizados");

    return NULL;
}

// ================= MAIN =================
int main() {
   
    struct timespec inicio, fim;

    clock_gettime(CLOCK_MONOTONIC, &inicio);

    for (int i = 0; i < N_MUTEX; i++) {
    pthread_mutex_init(&bucket_mutex[i], NULL);
    }

    pthread_t t1, t2, t3, t4;

    ThreadArg arg1 = { "mqtt_senzemo_cx_bg.json" };
    ThreadArg arg2 = { "senzemo_cx_bg.json" };
    
    pthread_create(&t4, NULL, thread_log, NULL);

    log_msg("Iniciando processamento; em casos com multiplas datas sera considerada a ultima data registrada");
 
    pthread_create(&t1, NULL, ler_arquivo_thread, &arg1);
    pthread_create(&t2, NULL, ler_arquivo_thread, &arg2);
    pthread_create(&t3, NULL, thread_calculo, NULL);  
    
    pthread_join(t1, NULL);
    pthread_join(t2, NULL);

    pthread_mutex_lock(&mutex_leitura);
    leitura_finalizada = 1;
    pthread_cond_signal(&cond);
    pthread_mutex_unlock(&mutex_leitura);
    
    pthread_join(t3, NULL);

    printf("\n============================================================\n");
    printf("ANÁLISE DE DADOS DOS SENSORES - CityLivingLab\n");
    printf("Processamento utilizando pthreads\n");
    printf("============================================================\n");

    char menor[50], maior[50];

    strcpy(menor, formatar_data_ptbr(estat_mqtt.menor_data));
    strcpy(maior, formatar_data_ptbr(estat_mqtt.maior_data));

    printf("\nArquivo: %s\n", estat_mqtt.nome);
    printf("Registros lidos: %d\n", estat_mqtt.registros_lidos);
    printf("Duplicatas encontradas: %d\n", (estat_mqtt.registros_lidos - estat_mqtt.registros_validos));
    printf("Período: %s até %s\n", menor, maior);

    strcpy(menor, formatar_data_ptbr(estat_senzemo.menor_data));
    strcpy(maior, formatar_data_ptbr(estat_senzemo.maior_data));

    printf("\nArquivo: %s\n", estat_senzemo.nome);
    printf("Registros lidos: %d\n", estat_senzemo.registros_lidos);
    printf("Duplicatas encontradas: %d\n", (estat_senzemo.registros_lidos - estat_senzemo.registros_validos));
    printf("Período: %s até %s\n", menor, maior);

    char msg[55];
    snprintf(msg, sizeof(msg), "Total de registros processados: %d", total);
    log_msg(msg);

// ================= TEMPERATURA =================
printf("\n------------------------------------------------------------\n");
printf("TEMPERATURA (°C)\n");
printf("------------------------------------------------------------\n");
printf("Cidade            | Mín   | Data/Hora           | Máx   | Data/Hora           | Média\n");
printf("--------------------------------------------------------------------------------------\n");

char data1[50], data2[50];

strcpy(data1, formatar_data_ptbr(cx.dtmin));
strcpy(data2, formatar_data_ptbr(cx.dtmax));

printf("Caxias do Sul     | %.2f | %-19s | %.2f | %-19s | %.2f\n", cx.tmin, data1, cx.tmax, data2, cx.mediaT);

strcpy(data1, formatar_data_ptbr(bg.dtmin));
strcpy(data2, formatar_data_ptbr(bg.dtmax));

printf("Bento Gonçalves   | %.2f | %-19s | %.2f | %-19s | %.2f\n", bg.tmin, data1, bg.tmax, data2, bg.mediaT);

// ================= UMIDADE =================
printf("\n------------------------------------------------------------\n");
printf("UMIDADE (%%)\n");
printf("------------------------------------------------------------\n");
printf("Cidade            | Mín   | Data/Hora           | Máx    | Data/Hora           | Média\n");
printf("--------------------------------------------------------------------------------------\n");

strcpy(data1, formatar_data_ptbr(cx.dumin));
strcpy(data2, formatar_data_ptbr(cx.dumax));

printf("Caxias do Sul     | %.2f | %-19s | %.2f | %-19s | %.2f\n", cx.umin, data1, cx.umax, data2, cx.mediaU);

strcpy(data1, formatar_data_ptbr(bg.dumin));
strcpy(data2, formatar_data_ptbr(bg.dumax));

printf("Bento Gonçalves   | %.2f | %-19s | %.2f | %-19s | %.2f\n", bg.umin, data1, bg.umax, data2, bg.mediaU);


// ================= PRESSÃO =================
printf("\n------------------------------------------------------------\n");
printf("PRESSÃO ATMOSFÉRICA (hPa)\n");
printf("------------------------------------------------------------\n");
printf("Cidade            | Mín    | Data/Hora           | Máx    | Data/Hora           | Média\n");
printf("-----------------------------------------------------------------------------------------\n");

strcpy(data1, formatar_data_ptbr(cx.dpmin));
strcpy(data2, formatar_data_ptbr(cx.dpmax));

printf("Caxias do Sul     | %.2f | %-19s | %.2f | %-19s | %.2f\n", cx.pmin, data1, cx.pmax, data2, cx.mediaP);

strcpy(data1, formatar_data_ptbr(bg.dpmin));
strcpy(data2, formatar_data_ptbr(bg.dpmax));

printf("Bento Gonçalves   | %.2f | %-19s | %.2f | %-19s | %.2f\n", bg.pmin, data1, bg.pmax, data2, bg.mediaP);

    // ================= BATERIA =================
    printf("\n------------------------------------------------------------\n");
    printf("BATERIA\n");
    printf("------------------------------------------------------------\n");
    printf("Cidade            | Inicial (V) | Final (V) | Consumo (V)\n");
    printf("------------------------------------------------------------\n");

    printf("Caxias do Sul     | %.2f        | %.2f      | %.2f\n", cx.bat_ini, cx.bat_fim, cx.bat_ini - cx.bat_fim);

    printf("Bento Gonçalves   | %.2f        | %.2f      | %.2f\n", bg.bat_ini, bg.bat_fim, bg.bat_ini - bg.bat_fim);

    // ================= SF =================
    printf("\n------------------------------------------------------------\n");
    printf("SPREADING FACTORS UTILIZADOS\n");
    printf("------------------------------------------------------------\n");
    printf("Cidade            | SF utilizados\n");
    printf("------------------------------------------------------------\n");

    printf("Caxias do Sul     | ");
    for (int i = 0; i < 6; i++)
        if (cx.sf_usados[i]) printf("SF%d ", i + 7);
    printf("\n");

    printf("Bento Gonçalves   | ");
    for (int i = 0; i < 6; i++)
        if (bg.sf_usados[i]) printf("SF%d ", i + 7);
    printf("\n");

    // ================= DESEMPENHO =================
    printf("\n------------------------------------------------------------\n");
    printf("DESEMPENHO\n");
    printf("------------------------------------------------------------\n");
    printf("Threads utilizadas: 4\n");
    printf(" - Thread 1: leitura do arquivo mqtt_senzemo_cx_bg.json\n");
    printf(" - Thread 2: leitura do arquivo senzemo_cx_bg.json\n");
    printf(" - Thread 3: cálculo das estatísticas\n");
    printf(" - Thread 4: registro de logs\n");

    printf("\nArquivo de log gerado: processamento.log\n");

    printf("\n============================================================\n");
    printf("Processamento finalizado com sucesso.\n");
    printf("============================================================\n");

    // ================= LIMPAR HASH TABLE =================
    for (int i = 0; i < HASH_SIZE; i++) {
    HashNode *atual = hash_table[i];
    while (atual) {
        HashNode *tmp = atual;
        atual = atual->prox;
        free(tmp->chave);  // liberar a string
        free(tmp);
    }
    }   

    log_msg("Processamento finalizado com sucesso\n");

    stop_log_thread();
    pthread_join(t4, NULL);

    pthread_mutex_destroy(&mutex_medicoes);
    pthread_mutex_destroy(&mutex_leitura);

    pthread_cond_destroy(&cond);

    pthread_mutex_destroy(&log_queue.mutex);
    pthread_cond_destroy(&log_queue.cond);

    for (int i = 0; i < N_MUTEX; i++) {
        pthread_mutex_destroy(&bucket_mutex[i]);
    }

    clock_gettime(CLOCK_MONOTONIC, &fim);

    double tempo = (fim.tv_sec - inicio.tv_sec) + (fim.tv_nsec - inicio.tv_nsec) / 1e9;

    printf("Tempo total: %.3f segundos\n", tempo);

    return 0;
}