use serde::{Deserialize, Serialize};
use sqlx::{Row,postgres::PgPool};
use log::{info, warn};
use std::env;
use serde_json::json;
use std::collections::HashMap;

#[derive(Debug)]
pub struct SendWebhook {
    pub nota: String,
    pub filial: String,
    pub serie: i32,
    pub previsao: String,
    pub rota: String,
}

#[tokio::main]
async fn main() {
    println!("SCRIPT: Iniciando o envio de webhooks...");
    dotenv::dotenv().ok();
    // let pool_tslog = PgPool::connect(&env::var("DATABASE_URL").unwrap())
    //     .await
    //     .unwrap();
    let pool_mssql = PgPool::connect(&env::var("MSSQL_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let pool_new = PgPool::connect(&env::var("NEW_DATABASE_URL").unwrap())
        .await
        .unwrap();

    // envia finalização de viagem

    let enviar_webhook = sqlx::query("SELECT nf, data_entrega::text, status, id_filial, n_serie,id_sm FROM notas_webhook WHERE enviado = false")
        .fetch_all(&pool_new)
        .await
        .unwrap();
    
    for row in enviar_webhook {
        let nf: i32 = row.get("nf");
        let data_entrega: String = row.get("data_entrega");
        let status: i16 = row.get("status");
        let id_filial: String = row.get("id_filial");
        let n_serie: i32 = row.get("n_serie");
        let id_sm: Option<i64> = row.get("id_sm");

        let id_rota = sqlx::query("SELECT id_nome_rota FROM site_solicitacao_monitoramento
            WHERE cdsolicitacao = $1")
            .bind(id_sm)
            .fetch_one(&pool_mssql)
            .await;

        let id_rota: i32 = match id_rota {
            Ok(row) => row.get("id_nome_rota"),
            Err(_) => {
                warn!("Erro ao buscar id_nome_rota para id_sm: {:?}", id_sm);
                0 // Retorna 0 se não encontrar
            }
        };
            

        let nome_rota: String = if id_rota > 0 {
            sqlx::query("SELECT nome FROM rt_rotas_nome WHERE \"cdNomeRota\" = $1")
                .bind(id_rota)
                .fetch_one(&pool_mssql)
                .await
                .map(|row| row.get("nome"))
                .unwrap_or_else(|_| "Não Informado".to_string())
        } else {
            "Não Informado".to_string()
        };

        let nf_value = format!("{:0>9}", nf);

        let result = webhook_solarpower(nf_value.clone(), data_entrega.clone(), status as i32, id_filial.clone(), n_serie, nome_rota.clone()).await;

        if result.is_ok() {
            let (success, body, status_code) = result.unwrap();
            if success {
                // panic!("Webhook enviado com sucesso: {:?}", body);
                sqlx::query("UPDATE notas_webhook SET (enviado, req_body,req_code, data_envio) = (true, $1,$2, now() AT TIME ZONE 'America/Sao_Paulo') WHERE nf = $3")
                    .bind(body)
                    .bind(status_code)
                    .bind(nf)
                    .execute(&pool_new)
                    .await
                    .unwrap();

                println!("Dados enviados para solarpower com sucesso NF: {}", nf);
                let enviado = format!(
                    "NF:{} - Data:{} - Status:{} - Filial:{} - Serie:{} - Rota:{}",
                    nf_value, data_entrega, status, id_filial, n_serie, nome_rota
                );
                envia_log(format!("Enviando para solarpower : {}", enviado)).await;
            } else {
                sqlx::query("UPDATE notas_webhook SET (req_body,req_code) = ($1,$2) WHERE nf = $3")
                    .bind(&body)
                    .bind(status_code)
                    .bind(nf)
                    .execute(&pool_new)
                    .await
                    .unwrap();
                println!("Erro ao enviar dados para solarpower: {:?}", body);
            }
        } else {
            println!("Erro ao enviar dados para solarpower: {:?}", result.err());
        }
    }

    // envia cadastro de viagem

    let entregas_sm = sqlx::query("SELECT *, previsao::text as previsao_text, nf::text as nf_text,id_sm
    FROM viagens_webhook WHERE enviado = false AND n_serie != 0")
        .fetch_all(&pool_new)
        .await
        .unwrap();

    let mut agrupado_por_id_sm: HashMap<i64, Vec<SendWebhook>> = HashMap::new();

    for row in entregas_sm {
        let id_sm: Option<i64> = row.get("id_sm");
        if let Some(id_sm) = id_sm {
            let nf_str: String = row.get("nf_text");
            let nf = format!("{:0>9}", nf_str);
        
            let webhook = SendWebhook {
                nota: nf,
                filial: row.get("id_filial"),
                serie: row.get("n_serie"),
                previsao: row.get("previsao_text"),
                rota: row.get("nome_rota"),
            };
        
            agrupado_por_id_sm
                .entry(id_sm)
                .or_insert_with(Vec::new)
                .push(webhook);
        } else {
            println!("Aviso: Registro com id_sm nulo ignorado.");
        }
    }

    for (id_sm, entregas_webhook) in agrupado_por_id_sm {
        if let Ok((success, body, status_code)) = enviar_webhook_sm(entregas_webhook).await {
            if success {
                println!("Dados enviados com sucesso para id_sm: {}", id_sm);
            } else {
                println!("Erro ao enviar dados para id_sm {}: {:?}", id_sm, body);
            }
        } else {
            println!("Erro ao enviar dados para id_sm: {}", id_sm);
        }
    }

    // fechando as conexões
    pool_mssql.close().await;
    pool_new.close().await;
}

async fn envia_log(data: String) {
    const ENDPOINT_LOG: &str = "https://chatbot.linksistema.com.br/hooks/67d9d14a4f933df5f6934524/yAac2XnYF5R68AvAWPR2TLzxRF9wXZFaxSSs9eoY3SBfrNpa";

    let client = reqwest::Client::new();

    let res = client
        .post(ENDPOINT_LOG)
        .json(&serde_json::json!({
            "text": data
        }))
        .send()
        .await
        .unwrap();

    if res.status() != 200 {
        warn!("erro dos brabo")
    } else {
        info!("deu bom")
    }
}

pub async fn webhook_solarpower(nf: String, data_entrega: String, status: i32, id_filial: String, n_serie: i32, rota: String) -> Result<(bool, String, i32), reqwest::Error> {
    #[derive(Serialize, Deserialize, Debug)]
    pub struct RetornoAuth {
        success: bool,
        token: String,
    }

    const ENDPOINT_AUTH_solarpower: &str = "https://empresa.solarpower.com.br/auth/v1/";
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()?;

    let request_token = client
        .post(ENDPOINT_AUTH_solarpower)
        .json(&serde_json::json!({
            "username": "empresa",
            "password": "4B%tK6%~9xIZ"
        }))
        .send()
        .await?;

    let response_text = request_token.text().await.unwrap();
    let retorno_auth: RetornoAuth = serde_json::from_str(&response_text).unwrap();

    const ENDPOINT_DELIVERY_solarpower: &str = "https://empresa.solarpower.com.br/webhook/v1/delivery";
    let res = client
        .post(ENDPOINT_DELIVERY_solarpower)
        .json(&serde_json::json!({
            "nf": nf,
            "data_entrega": data_entrega,
            "status": status,
            "id_filial": id_filial,
            "n_serie": n_serie,
            "rota": rota
        }))
        .bearer_auth(retorno_auth.token)
        .send()
        .await?;

    let status = res.status();
    let status_code = res.status(); // Clone the status before consuming `res`
    let body = res.text().await?;

    if status_code.is_success() {
        info!("Dados enviados para solarpower com sucesso");
        Ok((true, body.to_string(), status_code.as_u16() as i32))
    } else {
        warn!("Erro ao enviar dados para solarpower: {:?}", status_code);
        envia_log(format!("Erro no webhook body: {:?} - status: {:?}", body, status_code)).await;
        Ok((false, body.to_string() ,status_code.as_u16() as i32))
    }
}

async fn enviar_webhook_sm(webhooks: Vec<SendWebhook>)-> Result<(bool, String, i32), reqwest::Error> {
    const ENDPOINT_AUTH_solarpower: &str = "https://empresa.solarpower.com.br/auth/v1/";
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()?;

    let request_token = client
        .post(ENDPOINT_AUTH_solarpower)
        .json(&serde_json::json!({
            "username": "empresa",
            "password": "4B%tK6%~9xIZ"
        }))
        .send()
        .await?;

    let response_text = request_token.text().await.unwrap();
    let retorno_auth: serde_json::Value = serde_json::from_str(&response_text).unwrap();
    
    // if webhooks.iter().any(|webhook| webhook.serie == 0 || webhook.filial.is_empty() || webhook.filial == "0") {
    //     return Ok((false, "Filial ou série inválida".to_string(), 400));
    // }

    const ENDPOINT_DELIVERY_solarpower: &str = "https://empresa.solarpower.com.br/webhook/v1/delivery/prediction";
    // const ENDPOINT_DELIVERY_solarpower: &str = "https://n8n.linksistema.com.br/webhook/webhook";
    let res = client
        .post(ENDPOINT_DELIVERY_solarpower)
        .json(&serde_json::json!({
            "predictions": webhooks.iter().map(|webhook| {
                json!({
                    "nota": webhook.nota,
                    "filial": webhook.filial,
                    "serie": webhook.serie.to_string(),
                    "previsao": webhook.previsao,
                    "rota": webhook.rota
                })
            }).collect::<Vec<_>>()
        }))
        .bearer_auth(retorno_auth.get("token").and_then(|v| v.as_str()).unwrap_or_default())
        .send()
        .await?;

    let status = res.status();
    let status_code = res.status(); // Clone the status before consuming `res`
    let body = res.text().await?;

    if status_code.is_success() {
        sqlx::query("UPDATE viagens_webhook SET (enviado, req_body, req_code, data_envio) = (true, $1, $2, now() AT TIME ZONE 'America/Sao_Paulo') WHERE nf = ANY($3)")
            .bind(&body)
            .bind(status_code.as_u16() as i32)
            .bind(&webhooks.iter().map(|w| w.nota.parse::<i32>().unwrap_or_default()).collect::<Vec<_>>())
            .execute(&sqlx::PgPool::connect(&env::var("NEW_DATABASE_URL").unwrap()).await.unwrap())
            .await
            .unwrap();
        Ok((true, body.to_string(), status_code.as_u16() as i32))
    } else {
        sqlx::query("UPDATE viagens_webhook SET req_body = $1, req_code = $2 WHERE nf = ANY($3)")
            .bind(&body)
            .bind(status_code.as_u16() as i32)
            .bind(&webhooks.iter().map(|w| w.nota.parse::<i32>().unwrap_or_default()).collect::<Vec<_>>())
            .execute(&sqlx::PgPool::connect(&env::var("NEW_DATABASE_URL").unwrap()).await.unwrap())
            .await
            .unwrap();
        Ok((false, body.to_string() ,status_code.as_u16() as i32))
    }
}