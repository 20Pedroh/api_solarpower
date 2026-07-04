use std::{env, fs};
use dotenv::dotenv;
use sqlx::postgres::PgPool;
use sqlx::Row;
// use serde::{Serialize, Deserialize};
use serde_json::{json, Value};
use indexmap::IndexMap;
use redis::Commands;
use log::{info, warn};

#[tokio::main]
async fn main() {
    println!("SCRIPT: Iniciando script de viagens");
    dotenv().ok();
    let pool_mssql = PgPool::connect(&env::var("MSSQL_DATABASE_URL").unwrap()).await.unwrap();
    let pool_new = PgPool::connect(&env::var("NEW_DATABASE_URL").unwrap()).await.unwrap();

    let cd_equipamentos: Vec<String> = sqlx::query("select case when e.cdsistema=17 then e.\"idSascar\"::text else e.nrequipamento end as nrequipamento
        from veiculos_clientes_relacao vcr
        left join
            veiculos_truck vt on vt.cdtruck = vcr.cdtruck 
        left join 
            veiculos_equipamento_relacao ver on ver.cdtruck = vcr.cdtruck
        left join equipamento e on e.cdequipamento =  ver.cdequipamento
        where 
            vcr.cdcliente=1949
        and vcr.cdcliente = ver.cdcliente
        order by 
        vt.placa")
    .fetch_all(&pool_mssql)
    .await
    .unwrap()
    .iter()
    .map(|row| row.get(0))
    .collect();

    for equipamento in cd_equipamentos {

        let buscar_sm = sqlx::query("SELECT placa_veic, destino,
            EXTRACT(epoch FROM (data_inicio_viagem::date + (prev_hora_inicio - prev_hora_inicio::date)))::int AS data_inicio_viagem,
            EXTRACT(epoch FROM (data_fim_viagem::date + (prev_hora_chegada - prev_hora_chegada::date)))::int AS data_fim_viagem,
            endereco_destino,
            cdsolicitacao
            FROM site_solicitacao_monitoramento
            WHERE nrequipamento ~ '^\\{.*\\}$'  
            AND (nrequipamento::jsonb)->'0'->>'NREQUIPAMENTO' = $1
            AND status = 'ATIVO'
            AND tipo_solicitacao = 'CONCLUIDA'
            AND dtcad > now() at time zone 'America/Sao_Paulo' - interval '7 days'
            AND (visualizacao_cdcontr is null OR visualizacao_cdcontr <> 1)")
        .bind(&equipamento)
        .fetch_all(&pool_mssql)
        .await
        .unwrap();

        if buscar_sm.is_empty() {
            println!("Nenhum resultado encontrado para o equipamento: {}", equipamento);
            continue;
        }

        let mut destinos = Vec::new();
        let mut endereco_destino = Vec::new();
        let mut last_id: i64 = 0; 
        for row in &buscar_sm {
            let destino_str: String = row.get(1);
            let destinos_individuais: Vec<String> = destino_str.split(',').map(|s| s.trim().to_string()).collect();
            destinos.extend(destinos_individuais);

            let endereco_destino_str: String = row.get(4);
            let endereco_destino_individuais: Vec<String> = endereco_destino_str.split(',').map(|s| s.trim().to_string()).collect();
            let mut iter = endereco_destino_individuais.into_iter();
            while let Some(endereco) = iter.next() {
                // Adiciona o endereço completo diretamente
                endereco_destino.push(endereco);
            }
            // Atualiza o último ID processado
            last_id = row.get::<i64, _>("cdsolicitacao");
        };

        // redis.set::<&str, i64, ()>("last_run_viagem", last_id).unwrap();

        // println!("Destinos: {:?}", destinos);

        let destinos_clean = destinos.iter().map(|destino| {
            destino
                .trim_matches(|c| c == '"' || c == '[' || c == ']')
                .replace('/', "") // Remove '/'
                .replace('\\', "") // Remove '\'
        }).collect::<Vec<String>>();

        if !destinos_clean.iter().all(|destino| destino.chars().all(|c| c.is_numeric())) {
            println!("Destinos não são numéricos: {:?}", destinos_clean);
            continue;
        }
        
        if destinos_clean.is_empty() {
            println!("Nenhum destino valido encontrado: {:?}", destinos_clean);
            continue;
        }

        let destinos_json = convert_to_json(destinos_clean, endereco_destino);
        let placa_veic: String = buscar_sm[0].get::<String, _>("placa_veic");
        let data_inicio_previsto: i32 = buscar_sm[0].get("data_inicio_viagem");
        let data_fim_previsto: i32 = buscar_sm[0].get("data_fim_viagem");

        // Salva o último ID processado
        // save_state_to_file(last_id).unwrap();

        let equipamento_int: i64 = equipamento.parse().unwrap();
            
        let insret = sqlx::query("INSERT INTO viagens (
            placa,
            entregas,
            inicio_previsto,
            fim_previsto,
            id_equipamento,
            cadastro,
            id_sm
        ) VALUES ($1, $2::json, to_timestamp($3), to_timestamp($4), $5, now() AT TIME ZONE 'America/Sao_Paulo', $6) ON CONFLICT DO NOTHING")
        .bind(&placa_veic)
        .bind(&destinos_json) // Ensure this is a valid JSON string
        .bind(data_inicio_previsto)
        .bind(data_fim_previsto)
        .bind(equipamento_int) 
        .bind(&last_id)
        .execute(&pool_new)
        .await
        .unwrap();

        sqlx::query("UPDATE site_solicitacao_monitoramento SET visualizacao_cdcontr = 1 WHERE cdsolicitacao = $1")
            .bind(last_id)
            .execute(&pool_mssql)
            .await
            .unwrap();

        if insret.rows_affected() > 0 {
            println!("ID_sm: {} - Placa: {} - Destinos: {:?}", last_id, placa_veic, destinos_json);
        } else {
            println!("ID_sm: {} - Placa: {} - Destinos já inseridos", last_id, placa_veic);
        }
    }
    // verifica se existem canceladas

    let canceladas = sqlx::query("SELECT id, id_sm FROM viagens WHERE fim_viagem IS NULL")
        .fetch_all(&pool_new)
        .await
        .unwrap();

    for row in canceladas {
        let id: i32 = row.get(0);
        let id_sm: i64 = row.get(1);

        let sm_canceladas = sqlx::query("SELECT
            cdsolicitacao
            FROM site_solicitacao_monitoramento_cancelada
            WHERE cdsolicitacao = $1")
        .bind(id_sm)
        .fetch_all(&pool_mssql)
        .await
        .unwrap();

        if sm_canceladas.is_empty() {
            println!("Nenhum resultado encontrado para o ID: {}", id_sm);
            continue;
        }

        sqlx::query("DELETE FROM viagens WHERE id = $1")
            .bind(id)
            .execute(&pool_new)
            .await
            .unwrap();

        envia_log("Viagem cancelada".to_string() + " - ID: "+ &id.to_string() + " - ID_sm: "+ &id_sm.to_string()).await;
        println!("ID: {} - ID_sm: {} - Viagem cancelada", id, id_sm);
    }

    // fechando as conexões
    pool_mssql.close().await;
    pool_new.close().await;
}

fn convert_to_json(destinos: Vec<String>, endereco_destino: Vec<String>) -> String {
    let mut json_obj = IndexMap::new();

    for (i, destino) in destinos.iter().enumerate() {
        let destino_limpo = destino
            .trim_matches(|c| c == '"' || c == '[' || c == ']')
            .replace('/', "") // Remove '/'
            .replace('\\', ""); // Remove '\'

        let destino_formatado = format!("{:0>9}", destino_limpo);

        let cidade_estado = if let Some(endereco) = endereco_destino.get(i) {
            let endereco_decoded = endereco
                .trim_matches(|c| c == '"' || c == '[' || c == ']')
                .replace('/', ""); // Remove '/'

            // Tenta decodificar caracteres Unicode escapados
            match serde_json::from_str::<String>(&format!("\"{}\"", endereco_decoded)) {
                Ok(decoded) => decoded,
                Err(_) => endereco_decoded, // Retorna o original se falhar
            }
        } else {
            String::from("Não Informado") // Valor padrão caso não exista
        };

        json_obj.insert(destino_formatado.to_string(), json!([0, "", cidade_estado]));
    }

    serde_json::to_string(&json_obj).unwrap()
}

async fn envia_log(data: String) {
    const ENDPOINT_LOG: &str = "https://chatbotbot.linksistema.com.br/hooks/67d9d14a4f933df5f693452";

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