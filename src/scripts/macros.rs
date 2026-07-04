use chrono::{DateTime, Duration, Local, NaiveDateTime, Utc};
use log::{info, warn};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::Row;
use sqlx::{pool, postgres::PgPool};
use tonic::client;
use core::panic;
use std::{env, fs, result};
use redis::Commands;
use indexmap::IndexMap;

mod model;
// mod structs;

#[derive(Serialize, Deserialize)]
struct State {
    last_id_equipamento: Option<i64>,
    last_data_posicao: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct States {
    states: Vec<State>,
}

#[tokio::main]
async fn main() {
    println!("SCRIPT: Iniciando o script de macros");
    dotenv::dotenv().ok();

    let pool_tslog = PgPool::connect(&env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let pool_mssql = PgPool::connect(&env::var("MSSQL_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let pool_new = PgPool::connect(&env::var("NEW_DATABASE_URL").unwrap())
        .await
        .unwrap();

    // let client = redis::Client::open(std::env::var("REDIS_HOST").unwrap()).unwrap();
    // let mut redis = client.get_connection().unwrap();

    // println!("last_run_macros: {:?}", redis.get::<&str, i64>("last_run_macros"));

    let last_run: i64  = sqlx::query("SELECT last_value from seq_macros_solarpower")
        .fetch_one(&pool_tslog)
        .await
        .unwrap()
        .get(0);

    let cd_equipamentos: Vec<String> = sqlx::query("select case when e.cdsistema=17 then e.\"idSascar\"::text else e.nrequipamento end as nrequipamento
        from relacao_veiculos_clientes vcr
        left join
            veiculos_truck vt on vt.cdtruck = vcr.cdtruck 
        left join 
            veiculos_equipamento_relacao ver on ver.cdtruck = vcr.cdtruck
        left join equipamento e on e.cdequipamento =  ver.cdequipamento
        where 
            vcr.cdcliente IN (1949,2857)
        and vcr.cdcliente = ver.cdcliente
        order by 
        vt.placa")
    .fetch_all(&pool_mssql)
    .await
    .unwrap()
    .iter()
    .map(|row| row.get(0))
    .collect();

    // println!("cd_equipamentos: {:?}", cd_equipamentos);

    let rows = sqlx::query(
        "SELECT macro_desc, data_posicao, id_equipamento,macro,placa,sequence
        FROM positions
        WHERE id_sistema = 17
        AND sequence > $1
        AND macro is not null
        AND macro IN (63, 100, 64)
        AND id_equipamento = ANY($2::bigint[])",
    )
    .bind(last_run)
    .bind(&cd_equipamentos)
    .fetch_all(&pool_tslog)
    .await
    .unwrap();

    let max_sequence: i64 = rows.iter().map(|row| row.get("sequence")).max().unwrap_or(0);

    for row in rows {
        let id_equipamento: i64 = row.get("id_equipamento");
        let data_posicao_raw: Option<NaiveDateTime> = row.get("data_posicao");
        let data_posicao = data_posicao_raw.unwrap().format("%Y-%m-%d %H:%M:%S").to_string();
        let macro_id: i32 = row.get("macro");
        let macro_desc: Option<String> = row.get("macro_desc");
        let placa: String = row.get("placa");

        if macro_id == 63 {
            // Inicio de viagem

            sqlx::query("UPDATE viagens SET inicio_viagem = $1::timestamptz WHERE id_equipamento = $2 AND inicio_viagem IS NULL")
                .bind(data_posicao)
                .bind(id_equipamento)
                .execute(&pool_new)
                .await
                .unwrap();

            envia_log("Iniciando : ".to_owned() + macro_desc.as_ref().unwrap() + " - " + placa.as_str()).await;

            println!("iniciano viagem para equipamento: {}", id_equipamento);
        } else if macro_id == 100 {
            // Reinicio de viagem

            let re_nf = regex::Regex::new(r"ORDEN/NF:\[\s*(\d+)\s*\]").unwrap();
            let re_problem = regex::Regex::new(r"RESPOSTA:\[\s*(\d+)\s*\]").unwrap();

            let nf_value_raw: &str = match macro_desc.as_ref() {
                Some(desc) => match re_nf.captures(desc.as_str()) {
                    Some(captures) => captures.get(1).map(|m| m.as_str().trim()).unwrap_or(""),
                    None => {
                        send_alert(
                            placa.clone(),
                            "Macro Satelital sem NF".to_string(),
                            5,
                            id_equipamento,
                            data_posicao.clone(),
                        )
                        .await;
                        continue;
                    }
                },
                None => {
                    send_alert(
                        placa.clone(),
                        "Macro Satelital sem NF".to_string(),
                        5,
                        id_equipamento,
                        data_posicao.clone(),
                    )
                    .await;
                    continue;
                }
            };

            let nf_value = if nf_value_raw.len() < 9 {
                format!("{:0>9}", nf_value_raw)
            } else {
                nf_value_raw.to_string()
            };

            let att_entregas_result =
                sqlx::query("SELECT entregas::text FROM viagens WHERE id_equipamento = $1 AND entregas -> $2 IS NOT NULL")
                    .bind(id_equipamento)
                    .bind(&nf_value)
                    .fetch_one(&pool_new)
                    .await;

            // println!("att_entregas_result: {:?}", att_entregas_result);

            if let Ok(att_entregas) = att_entregas_result {
                let raw_json: String = att_entregas.get("entregas");
                let mut campo_json: IndexMap<String, Value> = serde_json::from_str(&raw_json).unwrap();

                // println!("campo_json: {:?}", campo_json);                

                let problem_value: i16 = re_problem
                    .captures(macro_desc.as_ref().expect("macro_desc is None").as_str())
                    .unwrap()
                    .get(1)
                    .unwrap()
                    .as_str()
                    .trim()
                    .parse()
                    .unwrap();

                if problem_value == 1 {
                    send_alert(
                        placa.clone(),
                        "Motorista informou Problema na entrega. NF: ".to_string() + &nf_value,
                        3,
                        id_equipamento,
                        data_posicao.clone(),
                    )
                    .await;
                }

                // atualiza o json de entregas
                if let Some(item) = campo_json.get_mut(&nf_value) {
                    let data_posicao_utc: NaiveDateTime = data_posicao_raw.expect("data_posicao_raw is None");
                    let save_position: i64 = data_posicao_utc.and_utc().timestamp() + 3600 * 3;
                    let entrega_value = if problem_value == 1 { 2 } else if problem_value == 2 { 1 } else { 0 };
                
                    // Verifica se o item é um array e faz a atualização
                    if let Some(existing_array) = item.as_array_mut() {
                        let id_filial = existing_array.get(3).and_then(|v| v.as_str()).unwrap_or("0").to_string();
                        let n_serie = existing_array.get(4).and_then(|v| v.as_i64()).unwrap_or(0);
                        let data_prevista:i64 = existing_array.get(5).and_then(|v| v.as_i64()).unwrap_or(0);
                        let cidade_estado = existing_array.get(2).and_then(|v| v.as_str()).unwrap_or("Não Informado").to_string();

                        *item = serde_json::json!([entrega_value, save_position, cidade_estado, id_filial, n_serie, data_prevista]);
                    } else {
                        *item = serde_json::json!([entrega_value, save_position, "Não Informado", 0, 0]);
                    }
                } else {
                    println!("NF value not found");
                    send_alert(
                        placa.clone(),
                        "NF não encontrada: ".to_string() + &nf_value,
                        2,
                        id_equipamento,
                        data_posicao.clone(),
                    )
                    .await;
                }

                // println!("nf_value: {:?}", nf_value);
                let json_string = serde_json::to_string(&campo_json).expect("Erro ao converter o campo_json para string");

                // Atualiza a viagem no banco de dados
                let update = sqlx::query("UPDATE viagens SET entregas = $1::json
                    WHERE id_equipamento = $2
                    AND entregas::jsonb ? $3")
                    .bind(json_string)
                    .bind(id_equipamento)
                    .bind(&nf_value)
                    .execute(&pool_new)
                    .await
                    .unwrap();

                
                if update.rows_affected() > 0 {
                    let valuepb = if problem_value == 1 { 2 } else if problem_value == 2 { 1 } else { 0 };
                    let nf_int: i32 = nf_value.parse().unwrap();
                    let id_filial: String = campo_json.get(&nf_value).unwrap()[3].as_str().unwrap_or("0").to_string();
                    let n_serie: i32 = campo_json.get(&nf_value).unwrap()[4].as_i64().unwrap_or_default() as i32;

                    if id_filial == "0" || id_filial == "" || n_serie == 0 {
                        continue;
                    }

                    let cd_sm = sqlx::query("SELECT id_sm FROM viagens WHERE entregas::jsonb ? $1")
                        .bind(&nf_value)
                        .fetch_one(&pool_new)
                        .await
                        .unwrap()
                        .get::<i64, _>("id_sm");

                    sqlx::query("INSERT INTO notas_webhook (nf, data_entrega, status, cadastro,id_filial,n_serie,id_sm) VALUES ($1, $2::timestamptz , $3 , now() AT TIME ZONE 'America/Sao_Paulo', $4, $5, $6)")
                        .bind(nf_int)
                        .bind(data_posicao)
                        .bind(valuepb)
                        .bind(id_filial)
                        .bind(n_serie)
                        .bind(cd_sm)
                        .execute(&pool_new)
                        .await
                        .unwrap();

                }else {
                    println!("No entregas found for id_equipamento: {}", id_equipamento);
                }

                envia_log("Entrega : ".to_owned() + macro_desc.as_ref().unwrap() + " - " + placa.as_str()).await;

            } else {
                println!("No entregas found for id_equipamento: {}", id_equipamento);
            }
        } else if macro_id == 64 {
            // Fim de Viagem

            sqlx::query("UPDATE viagens SET fim_viagem = $1::timestamptz WHERE id_equipamento = $2 AND inicio_viagem < $1::timestamptz  and fim_viagem IS NULL")
                .bind(&data_posicao)
                .bind(id_equipamento)
                .execute(&pool_new)
                .await
                .unwrap();

            envia_log("Finalizando : ".to_owned() + macro_desc.as_ref().unwrap() + " - " + placa.as_str()).await;

            let verify_entregas = sqlx::query("SELECT entregas FROM viagens WHERE id_equipamento = $1 and fim_viagem = $2::timestamptz")
                .bind(id_equipamento)
                .bind(&data_posicao)
                .fetch_one(&pool_new)
                .await;

            if let Ok(entregas) = verify_entregas {
            let campo_json: IndexMap<String, serde_json::Value> = serde_json::from_value(entregas.get::<serde_json::Value, _>("entregas").clone()).unwrap();
            let mut entregas_faltantes = Vec::new();

            for (key, value) in campo_json.iter() {
                if value.as_array().unwrap()[0].as_i64().unwrap() == 0 {
                    entregas_faltantes.push(key.clone());
                }
            }

                if entregas_faltantes.len() > 0 {
                    send_alert(
                        placa.clone(),
                        "Viagem Finalizada Com Entregas Pendentes. NF: ".to_string() + &entregas_faltantes.iter().map(|s| s.as_str()).collect::<Vec<&str>>().join(", "),
                        4,
                        id_equipamento,
                        data_posicao.clone(),
                    )
                    .await;
                }
            }

            println!("Finalizando viagem para equipamento: {}", id_equipamento);
        }
    }

    // redis.set::<&str, i64, ()>("last_run_macros", max_sequence).unwrap();
    if max_sequence > 0 {
        sqlx::query("SELECT setval('seq_macros_solarpower', $1, true)")
            .bind(max_sequence)
            .execute(&pool_tslog)
            .await
            .unwrap();
    }

    // fechando as conexões
    pool_mssql.close().await;
    pool_tslog.close().await;
    pool_new.close().await;

}

async fn send_alert(placa: String, tipo_alerta: String, id_alerta: i32, id_equipamento: i64, data_posicao: String) {
    let pool_new = PgPool::connect(&env::var("NEW_DATABASE_URL").unwrap())
        .await
        .unwrap();

    sqlx::query("INSERT INTO alertas (id_veiculo, tipo_alerta, id_alerta, cadastro, placa, data_posicao) VALUES ($1, $2, $3, now() AT TIME ZONE 'America/Sao_Paulo', $4, $5::timestamptz)")
        .bind(id_equipamento)
        .bind(tipo_alerta)
        .bind(id_alerta)
        .bind(placa)
        .bind(data_posicao)
        .execute(&pool_new)
        .await
        .unwrap();

    println!("Alerta para equipamento: {}", id_equipamento);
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
        warn!("erro")
    } else {
        info!("deu bom")
    }
}

