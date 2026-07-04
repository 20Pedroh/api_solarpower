use sqlx::postgres::PgPool;
use sqlx::Row;
use std::{thread, time,env};
use dotenv::dotenv;
// use std::process;

mod model;


#[tokio::main]
async fn main() {
    dotenv().ok();
    // let intervalo = time::Duration::from_secs(env::var("INTERVAL_MINUTES").unwrap().parse::<u64>().unwrap() * 60);

    // loop {
        let pool_mssql = PgPool::connect(&env::var("MSSQL_DATABASE_URL").unwrap()).await.unwrap();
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

        let int_equipamentos: Vec<i64> = cd_equipamentos.iter().map(|x| x.parse::<i64>().unwrap()).collect();
        
        let pool_tlog = PgPool::connect(&env::var("DATABASE_URL").unwrap()).await.unwrap();
        let rows = sqlx::query("SELECT id_equipamento,placa
            FROM last_position 
            WHERE id_sistema = 17 
            AND id_equipamento IN (
                SELECT id_veiculo 
                FROM sascar_veiculos 
                WHERE id_cliente = 404749
            )
            AND id_equipamento NOT IN (SELECT id_veiculo FROM sascar_veiculos WHERE id_cliente = 404749 AND id_veiculo = ANY($1))")
        .bind(&int_equipamentos)
        .fetch_all(&pool_tlog)
        .await
        .unwrap();

        // println!("Number of rows: {}", rows.len());
        for row in rows {
            let id: i64 = row.get(0);
            let placa: String = row.get(1);
            model::id_equipamento(id, placa).await;
        }

        // println!("Sleeping for {} seconds", intervalo.as_secs());

        // Intervalo setado no arquivo .env
    //     thread::sleep(intervalo);
    // }

}