use sqlx::postgres::PgPool;
use sqlx::Row;
use std::env;
use chrono::NaiveTime;


pub async fn id_equipamento(id: i64, placa: String) {
    let pool_tlog = PgPool::connect(&env::var("DATABASE_URL").unwrap()).await.unwrap();
    let row = sqlx::query("SELECT count(*) as valor, data_posicao
        FROM positions WHERE 
        id_sistema = 17 and id_equipamento = $1
        and data_posicao > (now() AT TIME ZONE 'America/Sao_Paulo' - interval '1 hour')
        and data_posicao < (now() AT TIME ZONE 'America/Sao_Paulo')
        AND (ponto <->
        (
        SELECT ST_Centroid(ST_Collect(ponto)) AS centroide
        FROM positions WHERE id_sistema = 17 and id_equipamento = $1
        and data_posicao > (now() AT TIME ZONE 'America/Sao_Paulo' - interval '1 hour')
        and data_posicao < (now() AT TIME ZONE 'America/Sao_Paulo')
        )) > 0.0012 GROUP BY data_posicao")
    .bind(id)
    .fetch_one(&pool_tlog)
    .await;

    match row {
        Ok(row) => {
            let valor = row.get::<i64, _>("valor");
            let data_posicao: chrono::NaiveDateTime = row.get("data_posicao");
            let horario = verificar_horario(id).await;
    
            if valor > 2 && horario == false {
                println!("Equipamento {} fora da área", id);
                salvar_alerta((id, "Fora do horário".to_string(), 1, placa, data_posicao.time())).await;
            } else {
                println!("Equipamento {} dentro da área", id);
            }
        }
        Err(sqlx::Error::RowNotFound) => {
            println!("No rows found for id_equipamento: {}", id);
        }
        Err(e) => {
            eprintln!("Database error: {:?}", e);
        }
    }
}

async fn salvar_alerta(values: (i64, String, i16, String, NaiveTime)) {
    let pool_new = PgPool::connect(&env::var("NEW_DATABASE_URL").unwrap()).await.unwrap();
    sqlx::query("INSERT INTO alertas (id_veiculo,tipo_alerta,id_alerta,cadastro,placa,data_posicao) VALUES ($1,$2,$3, now() AT TIME ZONE 'America/Sao_Paulo', $4, $5)")
    .bind(values.0)
    .bind(values.1)
    .bind(values.2)
    .bind(values.3)
    .bind(values.4)
    .execute(&pool_new)
    .await
    .unwrap();

    println!("Alerta salvo");
   
}

pub async fn verificar_horario (id: i64) -> bool {
    let pool_new = PgPool::connect(&env::var("NEW_DATABASE_URL").unwrap()).await.unwrap();
    
    let dia_semana = sqlx::query("SELECT extract(dow from now() AT TIME ZONE 'America/Sao_Paulo')::int as dia_semana")
        .fetch_one(&pool_new)
        .await
        .unwrap()
        .get::<i32, _>("dia_semana");
    
    let query = format!(
        "SELECT \"{}\"[1] as hora_inicio, \"{}\"[2] as hora_fim
        FROM configuracao
        WHERE id_veiculo = $1",
        dia_semana, dia_semana
    );

    let horarios = sqlx::query(&query)
        .bind(id)
        .fetch_one(&pool_new)
        .await;

    let horarios = match horarios {
        Ok(horarios) => horarios,
        Err(_) => {
            println!("Horários não encontrados para o id_veiculo {}", id);
            return true; // Se não encontrar horários, considera que está dentro do horário
        }
    };

    let hora_inicio: NaiveTime = horarios.get("hora_inicio");
    let hora_fim: NaiveTime = horarios.get("hora_fim");

    let hora_atual: NaiveTime = sqlx::query("SELECT (now() AT TIME ZONE 'America/Sao_Paulo')::time as hora_atual")
    .fetch_one(&pool_new)
    .await
    .unwrap()
    .get("hora_atual");

    if hora_atual < hora_inicio || hora_atual > hora_fim {
        false
    } else {
        true
    }
}