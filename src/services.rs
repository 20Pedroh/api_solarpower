use rand::Rng;
use sqlx::Row;
use tonic::{body, client, metadata::{self, MetadataMap}, transport::{Channel, Server}, Request, Response, Status};
use core::panic;
use std::{env, fmt::format};
use serde_json::{json, Value, Map};
use std::collections::HashMap;
use indexmap::IndexMap;
use chrono::{format, NaiveDateTime, NaiveTime};
use serde::{Deserialize, Serialize};
use base64::engine::general_purpose::STANDARD_NO_PAD;
use base64::Engine;
use futures::stream::{self, StreamExt};

pub mod permissions {
    tonic::include_proto!("permissions");
}
pub mod solarpower {
    tonic::include_proto!("solarpower");
}

use permissions::permission_service_client::PermissionServiceClient;
use permissions::PermissionFullRequest;

async fn check_permission(
    client: &mut PermissionServiceClient<Channel>,
    token: &str,
    cliente_id: i32,
    empresa_id: i32,
    aplicacao: i32,
    nivel: i32,
) -> Result<bool, Status> {
    let mut request = tonic::Request::new(PermissionFullRequest {
        token: token.to_string(),
        cliente_id,
        empresa_id,
        aplicacao,
        nivel,
    });
    let permission = env::var("PERMISSION_TOKEN").unwrap();
    
    request.metadata_mut().insert(
        "authorization",
        permission.parse().unwrap(),
    );

    let response = client.checar_permissao(request).await?;
    Ok(response.into_inner().permissao)
}

fn verificar_proxima_entrega(entregas_raw: &str) -> Option<String> {
    let entregas: IndexMap<String, Vec<Value>> = serde_json::from_str(entregas_raw).unwrap_or_default();

    // Verifique se todas as entregas possuem o valor [0, ...]
    if entregas.values().all(|valores| valores[0] == Value::from(0)) {
        // Retorne a primeira entrega diretamente
        return entregas.iter().next().map(|(chave, valores)| {
            serde_json::to_string(&IndexMap::from([(chave.clone(), valores.clone())])).unwrap()
        });
    }

    // Ordene as entregas pela chave
    let mut entregas_ordenadas: Vec<(String, Vec<Value>)> = entregas.into_iter().collect();
    entregas_ordenadas.sort_by(|a, b| a.0.cmp(&b.0));

    // Encontre a última entrega realizada
    let mut ultima_entregue_index = None;
    for (i, (_, valores)) in entregas_ordenadas.iter().enumerate() {
        if valores[0] == Value::from(1) {
            ultima_entregue_index = Some(i);
        }
    }

    // Se a última entrega foi a última da lista, não há próxima
    if let Some(index) = ultima_entregue_index {
        if index + 1 < entregas_ordenadas.len() {
            let (chave, valores) = entregas_ordenadas[index + 1].clone();
            return Some(serde_json::to_string(&IndexMap::from([(chave, valores)])).unwrap());
        } else {
            return None;
        }
    }

    None
}

async fn permission_client() -> Result<PermissionServiceClient<Channel>, Status> {
    PermissionServiceClient::connect(env::var("PERMISSION_URL").unwrap())
        .await
        .map_err(|_| Status::internal("Erro ao conectar com o serviço de permissões"))
}

fn extract_token(metadata: &MetadataMap) -> Option<String> {
    metadata.get("authorization")
        .and_then(|header| header.to_str().ok())
        .map(|header| header.to_string())
}

use solarpower::{
    solarpower_response_server::solarpowerResponse, horario, Ajudante, Alerta, AlertaResponse, AllData, AllDataResponse, Destino, DetailData, DetailDataResponse, Domingo, GetPermission, Horario,Id,
    HorarioRequest, Instalador, Order, Origem, Period, PeriodAlert, PlacasCadastro, PlacasCadastroResponse, Previsao, Quarta, Quinta, Sabado, Segunda, Sexta, Terca, Veiculo,HorarioResponse,RetornaEntregasResponse,
    DatasHorario,SelectHorario,SelectHorarioResponse,Motorista,VeiculoCavalo,Entrega,DefaultResponse,AllTripsResponse,AllTrips,DelayResponse,DelayTrips,CadastroViagem,EntregasViagem,EntregasEdit,EntregasStruct,ViagemEdit,SmPendenteResponse,SmPendente
};

#[derive(Debug,Clone)]
pub struct MyGreeter {
    pub pool: sqlx::PgPool,
    pub new_pool: sqlx::PgPool,
    pub mssql_pool: sqlx::PgPool,
}

pub struct SendWebhook {
    pub nota: String,
    pub filial: String,
    pub serie: i32,
    pub previsao: String,
    pub rota: String,
}

#[derive(Debug, Deserialize)]
struct Claims {
    name: String,
    // adicione outros campos se necessário
}

fn convert_to_json(entregas: Vec<Entrega>) -> Value {
    let mut result = serde_json::Map::new();

    for entrega in entregas {
        result.insert(
            entrega.nome,
            json!([0, entrega.data_entrega,entrega.endereco]),
        );
    }

    Value::Object(result)
}

#[tonic::async_trait]
impl solarpowerResponse for MyGreeter {
    async fn busca_todos(&self, request: Request<GetPermission>)-> Result<Response<AllDataResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let cd_equipamentos: Vec<i32> = sqlx::query("select case when e.cdsistema=17 then e.\"idSascar\"::text else e.nrequipamento end as nrequipamento
            from veiculos_clientes_relacao vcr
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
        .fetch_all(&self.mssql_pool)
        .await
        .map_err(|_| Status::internal("Falhou"))?
        .iter()
        .map(|row| row.get::<String, _>("nrequipamento").parse::<i32>().unwrap_or_default())
        .collect();

        let row = sqlx::query!(
            r#"
            SELECT 
                placa, 
                referencia, 
                EXTRACT(epoch FROM data_posicao)::int AS date_posicao,
                ST_Y(ponto) AS lat,
                ST_X(ponto) AS lon,
                id_equipamento,
                CASE 
                    WHEN id_equipamento IN (SELECT id_veiculo FROM sascar_veiculos WHERE id_cliente = 404749 AND id_veiculo = ANY($1)) THEN 1
                    WHEN id_equipamento IN (SELECT id_veiculo FROM sascar_veiculos WHERE id_cliente = 473004 AND id_veiculo = ANY($1)) THEN 2
                    ELSE 0
                END AS categoria,
                odometro
            FROM last_position 
            WHERE id_sistema = 17 
            AND id_equipamento IN (
                SELECT id_veiculo 
                FROM sascar_veiculos 
                WHERE id_cliente IN (404749,473004)
            )
            "#,
            &cd_equipamentos
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|_| Status::internal("Failed to fetch data"))?;

        // if row.is_empty() {
        //     return Err(Status::not_found("Sem dados"));
        // }
        
        let response: Result<Vec<AllData>, Status> = row.iter().map(|row| {
            Ok(AllData {
                placa: row.placa.clone().unwrap_or_default(),
                referencia: row.referencia.clone().unwrap_or_default(),
                data_posicao: row.date_posicao.unwrap_or(0) as i64,
                latitude: row.lat.map_or_else(|| "".to_string(), |lat| lat.to_string()),
                longitude: row.lon.map_or_else(|| "".to_string(), |lon| lon.to_string()),
                id_equipamento: row.id_equipamento,
                tipo_veiculo: row.categoria.clone().unwrap_or_default(),
                odometro: row.odometro.unwrap_or_default()
            })
        }).collect();

        let response = response?;

        Ok(Response::new(AllDataResponse {data: response}))
    }

    async fn busca_prazo(&self, request: Request<Period>) -> Result<Response<DetailDataResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let date_start = dados.data_inicio as f64;
        let date_end = dados.data_fim as f64;

        if date_start == 0.0 || date_end == 0.0 {
            return Err(Status::invalid_argument("Invalid date"));
        }

        let cd_equipamentos: Vec<i32> = sqlx::query("select case when e.cdsistema=17 then e.\"idSascar\"::text else e.nrequipamento end as nrequipamento
            from veiculos_clientes_relacao vcr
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
        .fetch_all(&self.mssql_pool)
        .await
        .map_err(|_| Status::internal("Falhou"))?
        .iter()
        .map(|row| row.get::<String, _>("nrequipamento").parse::<i32>().unwrap_or_default())
        .collect();

        let row = sqlx::query!("SELECT referencia,
            EXTRACT(epoch FROM data_posicao)::int as date_posicao,
            ST_Y(ponto) AS lat,
            ST_X(ponto) AS lon,
            CASE WHEN id_equipamento IN (SELECT id_veiculo FROM sascar_veiculos WHERE id_cliente in (404749, 473004) AND id_veiculo = ANY($1)) THEN 1
                WHEN id_equipamento IN (SELECT id_veiculo FROM sascar_veiculos WHERE id_cliente = 473004 AND id_veiculo = ANY($1)) THEN 2
            ELSE 0 END AS categoria
            FROM last_position 
            WHERE id_sistema = 17
            AND id_equipamento = ANY($1)
            AND data_posicao BETWEEN to_timestamp($2) AND to_timestamp($3)", &cd_equipamentos,date_start, date_end)
        .fetch_all(&self.pool)
        .await
        .map_err(|_| Status::internal("Failed to fetch data"))?;

        // if row.is_empty() {
        //     return Err(Status::not_found("Sem dados"));
        // }

        let response: Result<Vec<DetailData>, Status> = row.iter().map(|row| {
            Ok(DetailData {
                referencia: row.referencia.clone().unwrap_or_default(),
                data_posicao: row.date_posicao.unwrap_or(0) as i64,
                latitude: row.lat.map_or_else(|| "".to_string(), |lat| lat.to_string()),
                longitude: row.lon.map_or_else(|| "".to_string(), |lon| lon.to_string()),
                tipo_veiculo: row.categoria.clone().unwrap_or_default()
            })
        }).collect();

        let response = response?;

        Ok(Response::new(DetailDataResponse { data: response }))
    }

    async fn cadastra_ordem(&self, request: Request<Order>) -> Result<Response<()>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let instalador = dados.instalador.unwrap_or_default();
        let ajudante = dados.ajudante.unwrap_or_default();
        let veiculo = dados.veiculo.unwrap_or_default();
        let origem = dados.origem.unwrap_or_default();
        let destino = dados.destino.unwrap_or_default();
        let previsao = dados.previsao.unwrap_or_default();

        if instalador.cpf.is_empty() || instalador.nome.is_empty() || veiculo.placa.is_empty() || origem.nome.is_empty() || origem.endereco.is_empty() || destino.nome.is_empty() || destino.endereco.is_empty() || previsao.inicio == 0 {
            return Err(Status::invalid_argument("Campo obrigatório não preenchido"));
        }

        let row = sqlx::query("INSERT INTO ordem_servico (
            instalador_cpf,instalador_nome,instalador_nome_interno,instalador_regiao,ajudante_cpf,ajudante_nome,ajudante_nome_interno,veiculo_placa,veiculo_modelo,origem_nome,origem_endereco,destino_nome,destino_endereco,destino_regiao,previsao_inicio,previsao_fim)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)")
            .bind(if instalador.cpf.is_empty() { None } else { Some(instalador.cpf) })
            .bind(if instalador.nome.is_empty() { None } else { Some(instalador.nome) })
            .bind(if instalador.nome_utilizado_interno.is_empty() { None } else { Some(instalador.nome_utilizado_interno) })
            .bind(if instalador.regiao.is_empty() { None } else { Some(instalador.regiao) })
            .bind(if ajudante.cpf.is_empty() { None } else { Some(ajudante.cpf) })
            .bind(if ajudante.nome.is_empty() { None } else { Some(ajudante.nome) })
            .bind(if ajudante.nome_utilizado_interno.is_empty() { None } else { Some(ajudante.nome_utilizado_interno) })
            .bind(if veiculo.placa.is_empty() { None } else { Some(veiculo.placa) })
            .bind(if veiculo.modelo.is_empty() { None } else { Some(veiculo.modelo) })
            .bind(if origem.nome.is_empty() { None } else { Some(origem.nome) })
            .bind(if origem.endereco.is_empty() { None } else { Some(origem.endereco) })
            .bind(if destino.nome.is_empty() { None } else { Some(destino.nome) })
            .bind(if destino.endereco.is_empty() { None } else { Some(destino.endereco) })
            .bind(if destino.regiao_ou_filial.is_empty() { None } else { Some(destino.regiao_ou_filial) })
            .bind(if previsao.inicio == 0 { None } else { Some(previsao.inicio) })
            .bind(if previsao.fim == 0 { None } else { Some(previsao.fim) })
            .execute(&self.new_pool)
            .await
            .map_err(|_| Status::internal("Failed to insert data"))?;

        if row.rows_affected() == 0 {
            return Err(Status::internal("Failed to insert data"));
        }

        Ok(Response::new(()))
    }

    async fn buscar_viagem(&self, request: Request<Period>) -> Result<Response<AllTripsResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let date_start = dados.data_inicio as f64;
        let date_end = dados.data_fim as f64;

        if date_start == 0.0 || date_end == 0.0 {
            return Err(Status::invalid_argument("Invalid date"));
        }

        let row = sqlx::query("SELECT placa,id, entregas::text,
        entregas as entregas_raw, id_sm,
        id_equipamento,
            EXTRACT(epoch FROM inicio_viagem)::int as inicio_viagem,
            EXTRACT(epoch FROM fim_viagem)::int as fim_viagem,
            EXTRACT(epoch FROM inicio_previsto)::int as inicio_previsao,
            EXTRACT(epoch FROM fim_previsto)::int as fim_previsao,
            EXTRACT(epoch FROM cadastro)::int as cadastro,
            CASE WHEN inicio_viagem IS NULL THEN 0 
            WHEN fim_viagem IS NULL AND inicio_viagem IS NOT NULL THEN 1 
            WHEN inicio_viagem IS NOT NULL AND fim_viagem IS NOT NULL THEN 2 END as status
            FROM viagens
            WHERE cadastro BETWEEN to_timestamp($1) AND to_timestamp($2)")
        .bind(date_start)
        .bind(date_end)
        .fetch_all(&self.new_pool)
        .await
        .map_err(|_| Status::internal("Failed to fetch data"))?;

        // if row.is_empty() {
        //     return Err(Status::not_found("Sem dados"));
        // }

        let response: Result<Vec<AllTrips>, Status> = stream::iter(row.iter())
            .then(|row| async {
                let id_rota = sqlx::query("select nome 
                        from site_solicitacao_monitoramento 
                        left join rt_rotas_nome on rt_rotas_nome.\"cdNomeRota\" = site_solicitacao_monitoramento.id_nome_rota
                        where cdsolicitacao = $1")
                        .bind(row.get::<i64, _>("id_sm"))
                        .fetch_one(&self.mssql_pool)
                        .await
                        .map_err(|_| Status::internal("Failed to fetch route name"))?;

                let entregas_raw: serde_json::Value = row.get("entregas_raw");
                let proxima_entrega = verificar_proxima_entrega(&entregas_raw.to_string());

                let nome_rota: Option<String> = id_rota.get::<Option<String>, _>("nome");

                Ok(AllTrips {
                    placa: row.get::<Option<String>, _>("placa").unwrap_or_default(),
                    entregas: row.get::<String, _>("entregas"),
                    inicio_viagem: row.get::<Option<i32>, _>("inicio_viagem").unwrap_or_default(),
                    fim_viagem: row.get::<Option<i32>, _>("fim_viagem").unwrap_or_default(),
                    inicio_previsto: row.get::<Option<i32>, _>("inicio_previsao").unwrap_or_default(),
                    fim_previsto: row.get::<Option<i32>, _>("fim_previsao").unwrap_or_default(),
                    id_equipamento: row.get::<i64, _>("id_equipamento"),
                    cadastro: row.get::<i32, _>("cadastro") as i64,
                    status: row.get::<i32, _>("status"),
                    proxima_entrega: proxima_entrega.unwrap_or_default(),
                    id: row.get::<i32, _>("id"),
                    nome_rota: nome_rota.unwrap_or_default(),
                })
            })
            .collect::<Vec<Result<AllTrips, Status>>>()
            .await
            .into_iter()
            .collect();

        let response = response?;

        Ok(Response::new(AllTripsResponse { data: response }))
    }

    async fn buscar_viagens_iniciadas(&self, request: Request<GetPermission>) -> Result<Response<AllTripsResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        // let date_start = dados.data_inicio as f64;
        // let date_end = dados.data_fim as f64;

        // if date_start == 0.0 || date_end == 0.0 {
        //     return Err(Status::invalid_argument("Invalid date"));
        // }

        let row = sqlx::query("SELECT placa,id, entregas::text,id_equipamento, id_sm,
            entregas as entregas_raw,
            EXTRACT(epoch FROM inicio_viagem)::int as inicio_viagem,
            EXTRACT(epoch FROM fim_viagem)::int as fim_viagem,
            EXTRACT(epoch FROM inicio_previsto)::int as inicio_previsao,
            EXTRACT(epoch FROM fim_previsto)::int as fim_previsao,
            EXTRACT(epoch FROM cadastro)::int as cadastro,
            CASE WHEN inicio_viagem IS NULL THEN 0 
            WHEN fim_viagem IS NULL AND inicio_viagem IS NOT NULL THEN 1 
            WHEN inicio_viagem IS NOT NULL AND fim_viagem IS NOT NULL THEN 2 END as status
            FROM viagens
            WHERE fim_viagem IS NULL")
        .fetch_all(&self.new_pool)
        .await
        .map_err(|_| Status::internal("Failed to fetch data"))?;

        let response: Result<Vec<AllTrips>, Status> = stream::iter(row.iter())
            .then(|row| async {
                let id_rota = sqlx::query("select nome 
                        from site_solicitacao_monitoramento 
                        left join rt_rotas_nome on rt_rotas_nome.\"cdNomeRota\" = site_solicitacao_monitoramento.id_nome_rota
                        where cdsolicitacao = $1")
                        .bind(row.get::<i64, _>("id_sm"))
                        .fetch_one(&self.mssql_pool)
                        .await
                        .map_err(|_| Status::internal("Failed to fetch route name"))?;

                let nome_rota: Option<String> = id_rota.get::<Option<String>, _>("nome");

                let entregas_raw: serde_json::Value = row.get("entregas_raw");
                let proxima_entrega = verificar_proxima_entrega(&entregas_raw.to_string());

                Ok(AllTrips {
                    placa: row.get::<Option<String>, _>("placa").unwrap_or_default(),
                    entregas: row.get::<String, _>("entregas"),
                    inicio_viagem: row.get::<Option<i32>, _>("inicio_viagem").unwrap_or_default(),
                    fim_viagem: row.get::<Option<i32>, _>("fim_viagem").unwrap_or_default(),
                    inicio_previsto: row.get::<Option<i32>, _>("inicio_previsao").unwrap_or_default(),
                    fim_previsto: row.get::<Option<i32>, _>("fim_previsao").unwrap_or_default(),
                    id_equipamento: row.get::<i64, _>("id_equipamento"),
                    cadastro: row.get::<i32, _>("cadastro") as i64,
                    status: row.get::<i32, _>("status"),
                    proxima_entrega: proxima_entrega.unwrap_or_default(),
                    id: row.get::<i32, _>("id"),
                    nome_rota: nome_rota.unwrap_or_default(),
                })
            })
            .collect::<Vec<Result<AllTrips, Status>>>()
            .await
            .into_iter()
            .collect();

        // Filtrar apenas as viagens que possuem entregas pendentes
        let response: Vec<AllTrips> = response?
            .into_iter()
            .filter(|trip| {
                let entregas_raw: serde_json::Value = serde_json::from_str(&trip.entregas).unwrap_or_default();
                let entregas_map: IndexMap<String, Vec<Value>> = serde_json::from_value(entregas_raw).unwrap_or_default();
                entregas_map.values().any(|valores| valores[0] == Value::from(0))
            })
            .collect();

        Ok(Response::new(AllTripsResponse { data: response }))
    }

    async fn buscar_viagens_atrasos(&self, request: Request<Period>) -> Result<Response<DelayResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let date_start = dados.data_inicio as f64;
        let date_end = dados.data_fim as f64;

        if date_start == 0.0 || date_end == 0.0 {
            return Err(Status::invalid_argument("Invalid date"));
        }

        let row = sqlx::query("SELECT id,placa, entregas::text,
            entregas as entregas_raw,
            id_equipamento,
            EXTRACT(epoch FROM inicio_viagem)::int as inicio_viagem,
            EXTRACT(epoch FROM fim_viagem)::int as fim_viagem,
            EXTRACT(epoch FROM inicio_previsto)::int as inicio_previsao,
            EXTRACT(epoch FROM fim_previsto)::int as fim_previsao,
            EXTRACT(epoch FROM cadastro)::int as cadastro,
            CASE WHEN inicio_viagem IS NULL THEN 0 
            WHEN fim_viagem IS NULL AND inicio_viagem IS NOT NULL THEN 1 
            WHEN inicio_viagem IS NOT NULL AND fim_viagem IS NOT NULL THEN 2 END as status
            FROM viagens
            WHERE cadastro BETWEEN to_timestamp($1) AND to_timestamp($2)
            AND fim_viagem IS NOT NULL")
        .bind(date_start)
        .bind(date_end)
        .fetch_all(&self.new_pool)
        .await
        .map_err(|_| Status::internal("Failed to fetch data"))?;

        let response : Result<Vec<DelayTrips>, Status> = row.iter().map(|row| {
            let entregas_raw: Value = row.get("entregas_raw");
            let entregas_map: IndexMap<String, Vec<Value>> = serde_json::from_value(entregas_raw).unwrap();
            let total_atransos = entregas_map
                .values()
                .filter(|valores| valores[0] == Value::from(0))
                .count();

            
            let entregas_atrasadas = entregas_map
                .iter()
                .filter(|(_, valores)| valores[0] == Value::from(0))
                .map(|(chave, valores)| {
                    let entrega = serde_json::to_string(&IndexMap::from([(chave.clone(), valores.clone())])).unwrap();
                    entrega
                })
                .collect::<Vec<String>>()
                .join(",");

            Ok(DelayTrips { 
                placa: row.get::<Option<String>, _>("placa").unwrap_or_default(),
                entregas: row.get::<String, _>("entregas"),
                inicio_viagem: row.get::<Option<i32>, _>("inicio_viagem").unwrap_or_default(),
                fim_viagem: row.get::<Option<i32>, _>("fim_viagem").unwrap_or_default(),
                inicio_previsto: row.get::<Option<i32>, _>("inicio_previsao").unwrap_or_default(),
                fim_previsto: row.get::<Option<i32>, _>("fim_previsao").unwrap_or_default(),
                id_equipamento: row.get::<i64, _>("id_equipamento"),
                cadastro: row.get::<i32, _>("cadastro") as i64,
                status: row.get::<i32, _>("status"),
                total_atraso: total_atransos as i32,
                viagens_atrasadas: entregas_atrasadas,
                id: row.get::<i32, _>("id"),
            })
        }).collect();

        let response = response?;

        Ok(Response::new(DelayResponse { data: response }))
    }

    async fn retorna_entregas(&self, request: Request<Period>) -> Result<Response<RetornaEntregasResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let date_start = dados.data_inicio as f64;
        let date_end = dados.data_fim as f64;

        if date_start == 0.0 || date_end == 0.0 {
            return Err(Status::invalid_argument("Invalid date"));
        }

        let row = sqlx::query("SELECT id_sm,
            (json_each(viagens.entregas)).key AS key,
            (((json_each(viagens.entregas)).value::json->0)::text)::int AS status,
            ((json_each(viagens.entregas)).value::json->1)::text AS data_entrega,
            ((json_each(viagens.entregas)).value::json->2)::text AS endereco,
            ((json_each(viagens.entregas)).value::json->3)::text AS id_filial,
            (((json_each(viagens.entregas)).value::json->4)::text)::int AS n_serie,
            (((json_each(viagens.entregas)).value::json->5)::text)::bigint AS data_prevista
        FROM viagens
        WHERE cadastro BETWEEN to_timestamp($1) AND to_timestamp($2)")
        .bind(date_start)
        .bind(date_end)
        .fetch_all(&self.new_pool)
        .await
        .map_err(|_| Status::internal("Failed to fetch data"))?;

        let response: Result<Vec<EntregasStruct>, Status> = stream::iter(row.iter())
        .then(|row| async {

            let id_rota = sqlx::query("select nome 
                from site_solicitacao_monitoramento 
                left join rt_rotas_nome on rt_rotas_nome.\"cdNomeRota\" = site_solicitacao_monitoramento.id_nome_rota
                where cdsolicitacao = $1")
                .bind(row.get::<i64, _>("id_sm"))
                .fetch_one(&self.mssql_pool)
                .await
                .map_err(|_| Status::internal("Failed to fetch route name"))?;

            let nome_rota: Option<String> = id_rota.get::<Option<String>, _>("nome");
            
            let data_entrega = if row.get::<String, _>("data_entrega").is_empty() || row.get::<String, _>("data_entrega") == "\"\"" || row.get::<String, _>("data_entrega") == "0" {
                0
            } else {
                row.get::<String, _>("data_entrega").parse::<i64>().unwrap_or(0)
            };

            Ok(EntregasStruct {
                nf: row.get::<String, _>("key"),
                status: row.get::<i32, _>("status"),
                data_entrega: data_entrega,
                endereco: row.get::<String, _>("endereco"),
                id_filial: row.get::<Option<String>, _>("id_filial").unwrap_or_default(),
                n_serie: row.get::<Option<i32>, _>("n_serie").unwrap_or(0),
                data_prevista: row.get::<Option<i64>, _>("data_prevista").unwrap_or(0),
                nome_rota: nome_rota.unwrap_or_default(),
            })
        }).collect::<Vec<Result<EntregasStruct, Status>>>()
        .await
        .into_iter()
        .collect();

        let response = response?;

        Ok(Response::new(RetornaEntregasResponse { data: response }))
    }

    async fn cadastrar_viagem(&self, request: Request<CadastroViagem>) -> Result<Response<DefaultResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let sm_url = env::var("SEND_SM_URL").unwrap_or_default();
        let sm_token = env::var("TOKEN_SM_URL").unwrap_or_default();

        let sm_client = reqwest::Client::new();

        let jwt_parts = token.split('.').collect::<Vec<&str>>();
        let jwt_payload = jwt_parts.get(1).unwrap();
        let jwt_payload_decoded = STANDARD_NO_PAD.decode(jwt_payload).unwrap();

        let jwt_email = match serde_json::from_slice::<serde_json::Value>(&jwt_payload_decoded) {
            Ok(value) => value.get("email").and_then(|v| v.as_str().map(|s| s.to_string())).unwrap_or_default(),
            Err(_) => return Err(Status::internal("Failed to decode JWT payload")),
        };

        let jwt_name = match serde_json::from_slice::<serde_json::Value>(&jwt_payload_decoded) {
            Ok(value) => value.get("name").and_then(|v| v.as_str().map(|s| s.to_string())).unwrap_or_default(),
            Err(_) => return Err(Status::internal("Failed to decode JWT payload")),
        };

        // let req_token = sm_client
        //     .post(sm_token)
        //     .header("Content-Type", "application/x-www-form-urlencoded")
        //     .body(format!(
        //         "client_id={}&grant_type={}&username={}&password={}",
        //         "linksistema".to_string(),
        //         "password".to_string(),
        //         "solarpower.api@linksistema.com.br".to_string(),
        //         "eU5XEW8w1YhX".to_string()
        //     ))
        //     .send()
        //     .await
        //     .map_err(|e| {
        //         eprintln!("Request error: {:?}", e);
        //         Status::internal("Failed to send request")
        //     })?;

        // let response_json = req_token
        // .json::<serde_json::Value>()
        // .await
        // .map_err(|e| {
        //     eprintln!("Failed to parse JSON response: {:?}", e);
        //     Status::internal("Failed to parse JSON response")
        // })?;
    
        // let token: String = response_json
        //     .get("access_token")
        //     .and_then(|v| v.as_str())
        //     .map(|s| s.to_string())
        //     .ok_or_else(|| {
        //         eprintln!("Failed to extract access token from response: {:?}", response_json);
        //         Status::internal("Failed to extract access token")
        //     })?;

        for entrega in &dados.data {
            let placa: String = entrega.placa.clone();
            let id_equipamento: i64 = entrega.id_equipamento;
            let motorista_cpf_cleaned: String = entrega.motorista_cpf.chars().filter(|c| c.is_digit(10)).collect();
            let motorista_cpf_int = regex::Regex::new(r"^\d{11}$").unwrap();
            let motorista_cpf = if motorista_cpf_int.is_match(&motorista_cpf_cleaned) {
                Some(motorista_cpf_cleaned)
            } else {
                None
            };
            let nome_motorista = entrega.nome_motorista.clone();
            let sm_pendente = entrega.sm_pendente;
            let id_pendente = Some(entrega.id_pendente).unwrap_or(0);
            let id_rota = Some(entrega.id_rota).unwrap_or(0);

            let nome_rota: String = if id_rota > 0 {
                sqlx::query("SELECT nome FROM rt_rotas_nome WHERE \"cdNomeRota\" = $1")
                    .bind(id_rota)
                    .fetch_one(&self.mssql_pool)
                    .await
                    .map_err(|_| Status::internal("Failed to fetch route name"))?
                    .get("nome")
            } else {
                "Não Informado".to_string()
            };

            let mut entregas: Vec<EntregasViagem> = entrega.entregas.clone();
            let data_carregamento_timestamp = NaiveDateTime::from_timestamp(entrega.data_carregamento, 0)
                .format("%d/%m/%Y")
                .to_string();

            let data_inicio_timestamp = NaiveDateTime::from_timestamp(entrega.inicio_previsto, 0)
                .format("%d/%m/%Y")
                .to_string();

            let data_fim_timestamp = NaiveDateTime::from_timestamp(entrega.fim_previsto, 0)
                .format("%d/%m/%Y")
                .to_string();

            let hora_inicio = NaiveTime::from_num_seconds_from_midnight_opt((entrega.inicio_previsto % 86400) as u32, 0)
                .map(|time| time.format("%H:%M").to_string())
                .unwrap_or_else(|| "Invalid Time".to_string());

            let hora_fim = NaiveTime::from_num_seconds_from_midnight_opt((entrega.fim_previsto % 86400) as u32, 0)
                .map(|time| time.format("%H:%M").to_string())
                .unwrap_or_else(|| "Invalid Time".to_string());

            if sm_pendente && id_pendente == 0 {

                let mut dados_sm: IndexMap<String, String> = IndexMap::new();

                dados_sm.insert("placa".to_string(), entrega.placa.clone());
                dados_sm.insert("id_equipamento".to_string(), entrega.id_equipamento.to_string());
                dados_sm.insert("motorista_cpf".to_string(), motorista_cpf.unwrap_or_default());
                dados_sm.insert("data_carregamento".to_string(), data_carregamento_timestamp.clone());
                dados_sm.insert("data_inicio".to_string(), data_inicio_timestamp.clone());
                dados_sm.insert("data_fim".to_string(), data_fim_timestamp.clone());
                dados_sm.insert("hora_inicio".to_string(), hora_inicio.clone());
                dados_sm.insert("hora_fim".to_string(), hora_fim.clone());
                dados_sm.insert("local_origem".to_string(), entrega.origem_endereco.clone());
                dados_sm.insert("local_destino".to_string(), entregas.iter().map(|entrega| entrega.nf.clone()).collect::<Vec<_>>().join(","));
                dados_sm.insert("endereco_origem".to_string(), entrega.origem_endereco.clone());
                dados_sm.insert("endereco_destino".to_string(), entregas.iter().map(|entrega| entrega.endereco.clone()).collect::<Vec<_>>().join(","));
                dados_sm.insert("data_carregamento".to_string(), data_carregamento_timestamp.clone());
                dados_sm.insert("valor_carga".to_string(), entrega.valor_carga.to_string());
                dados_sm.insert("tipo_carga".to_string(), entrega.tipo_carga.clone());
                dados_sm.insert("nome_motorista".to_string(), nome_motorista.clone());
                dados_sm.insert("id_rota".to_string(), id_rota.to_string());
                dados_sm.insert(
                    "entregas".to_string(),
                    serde_json::to_string(&entregas.iter().map(|entrega| {
                        let nf = entrega.nf.clone();
                        let endereco = entrega.endereco.clone();
                        let id_filial = entrega.id_filial.clone();
                        let n_serie = entrega.n_serie.clone();
                        let data_prevista = entrega.data_prevista;
                        IndexMap::from([
                            ("nf".to_string(), json!(nf)),
                            ("endereco".to_string(), json!(endereco)),
                            ("id_filial".to_string(), json!(id_filial)),
                            ("n_serie".to_string(), json!(n_serie)),
                            ("data_prevista".to_string(), json!(data_prevista)),
                        ])
                    }).collect::<Vec<_>>()).unwrap_or_default()
                );

                let dados_sm_json = serde_json::to_string(&dados_sm).unwrap_or_default();

                let row = sqlx::query("INSERT INTO sm_pendentes (dados, cadastro) VALUES ($1::json, now())")
                    .bind(dados_sm_json)
                    .execute(&self.new_pool)
                    .await
                    .map_err(|e| {
                        eprintln!("Database error: {:?}", e);
                        Status::internal("Failed to insert data")
                    })?;

                continue;
            }

            // let id_cliente_sm = Some(entrega.id_cliente_sm).unwrap_or(1949);

            let mut sm_obj = Map::new();

            // cliente
            sm_obj.insert("cliente".to_string(), json!({
                "solicitante": jwt_name,
                "email_retorno": jwt_email,
            }));

            // viagem
            sm_obj.insert("viagem".to_string(), json!({
                "local_origem": entrega.origem_endereco,
                "local_destino": entregas.iter().map(|entrega| entrega.nf.clone()).collect::<Vec<_>>(),
                "endereco_origem": entrega.origem_endereco,
                "endereco_destino": entregas.iter().map(|entrega| entrega.endereco.clone()).collect::<Vec<_>>(),
                "data_inicio": data_inicio_timestamp,
                "data_fim": data_fim_timestamp,
                "hora_inicio": hora_inicio,
                "hora_fim": hora_fim,
            }));

            // veiculo
            sm_obj.insert("veiculo".to_string(), json!({
                "placa": entrega.placa,
                "motorista_cpf": motorista_cpf
            }));

            // carga
            sm_obj.insert("carga".to_string(), json!({
                "data": data_carregamento_timestamp,
                "valor": entrega.valor_carga,
                "tipo": entrega.tipo_carga
            }));

            // Condicionalmente adiciona "planejamento" se id_rota > 0
            if id_rota > 0 {
                sm_obj.insert("planejamento".to_string(), json!({
                    "rota": id_rota
                }));
            }

            // Envia o request com o JSON final
            let resp = sm_client
                .post(&sm_url)
                .header("Content-Type", "application/json")
                .header("authorization", format!("{}", token))
                .header("cliente_id", dados.id_cliente)
                .header("empresa_id", 1)
                .json(&json!({ "sm": sm_obj }))
                .send()
                .await
                .map_err(|_| Status::internal("Failed to send request"))?;

            let response_json = resp
                .json::<serde_json::Value>()
                .await
                .map_err(|e| {
                    eprintln!("Failed to parse JSON response: {:?}", e);
                    Status::internal("Failed to parse JSON response")
                })?;

            if response_json.get("STATUS").and_then(|v| v.as_bool()) == Some(false) {

                let strin_json = response_json.to_string();
                return Ok(Response::new(DefaultResponse {
                    response: format!("{}", strin_json),
                }));
            }

            if id_pendente != 0 {
                sqlx::query("UPDATE sm_pendentes SET ativado = TRUE WHERE id = $1")
                    .bind(id_pendente)
                    .execute(&self.new_pool)
                    .await
                    .map_err(|e| {
                        eprintln!("Database error: {:?}", e);
                        Status::internal("Failed to insert data")
                    })?;
            }

            let cdsolicitacao = response_json
                .get("CDSOLICITACAO")
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or_else(|| {
                    eprintln!("Failed to extract cdsolicitacao from response: {:?}", response_json);
                    Status::internal("Failed to extract cdsolicitacao")
                })?;

            let mut entregas_json: IndexMap<String, Vec<Value>> = IndexMap::new();
            // let entregas_webhook: Vec<SendWebhook> = entregas.iter().map(|entrega| {
            //     let nf = entrega.nf.clone();
            //     let endereco = entrega.endereco.clone();
            //     let id_filial = entrega.id_filial.clone();
            //     let n_serie = entrega.n_serie;
            //     let data_prevista = entrega.data_prevista;

            //     let data_formatada = NaiveDateTime::from_timestamp(data_prevista, 0)
            //         .format("%Y-%m-%d %H:%M:%S")
            //         .to_string();

            //     SendWebhook {
            //         nota: nf.clone(),
            //         filial: id_filial.clone(),
            //         serie: n_serie,
            //         previsao: data_formatada,
            //         rota: nome_rota.clone(),
            //     }
            // }).collect();

            // enviar_webhook_sm(entregas_webhook).await.map_err(|e| {
            //     tonic::Status::internal(format!("Failed to send webhook: {}", e))
            // })?;

            for entrega in &entregas {
                let nf = format!("{:0>9}", entrega.nf);
                let endereco = entrega.endereco.clone();
                let id_filial = entrega.id_filial.clone();
                let n_serie = entrega.n_serie.clone();
                let data_prevista = entrega.data_prevista;
                entregas_json.insert(nf.clone(), vec![0.into(), "".into(), endereco.into(), id_filial.into(), n_serie.into(), data_prevista.into()]);

                let int_nf = nf.clone().parse::<i32>().unwrap_or_default();

                sqlx::query("INSERT INTO viagens_webhook (nf, id_filial, nome_rota, n_serie, previsao,id_sm) VALUES ($1, $2, $3, $4, to_timestamp($5), $6)")
                    .bind(int_nf)
                    .bind(entrega.id_filial.clone())
                    .bind(nome_rota.clone())
                    .bind(n_serie)
                    .bind(data_prevista)
                    .bind(cdsolicitacao)
                    .execute(&self.new_pool)
                    .await
                    .map_err(|e| {
                        eprintln!("Database error: {:?}", e);
                        Status::internal("Failed to insert data")
                    })?;
            }

            let entregas_json = serde_json::to_string(&entregas_json).unwrap_or_default();
             
            let row = sqlx::query("INSERT INTO viagens (placa, entregas,id_equipamento, cadastro,id_sm,inicio_previsto,fim_previsto) VALUES ($1, $2::json, $3, now(),$4,to_timestamp($5),to_timestamp($6))")
                .bind(placa)
                .bind(entregas_json)
                .bind(id_equipamento)
                .bind(cdsolicitacao)
                .bind(entrega.inicio_previsto)
                .bind(entrega.fim_previsto)
                .execute(&self.new_pool)
                .await
                .map_err(|e| {
                    eprintln!("Database error: {:?}", e);
                    Status::internal("Failed to insert data")
                })?;

            println!("Rows affected: {}", row.rows_affected());

        }

        Ok(Response::new(DefaultResponse {
            response: "Viagem cadastrada com sucesso".to_string(),
        }))

    }

    async fn editar_entregas(&self, request: Request<EntregasEdit>) -> Result<Response<DefaultResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let jwt_parts = token.split('.').collect::<Vec<&str>>();
        let jwt_payload = jwt_parts.get(1).unwrap();
        let jwt_payload_decoded = STANDARD_NO_PAD.decode(jwt_payload).unwrap();

        let jwt_email = match serde_json::from_slice::<serde_json::Value>(&jwt_payload_decoded) {
            Ok(value) => value.get("email").and_then(|v| v.as_str().map(|s| s.to_string())).unwrap_or_default(),
            Err(_) => return Err(Status::internal("Failed to decode JWT payload")),
        };

        let jwt_name = match serde_json::from_slice::<serde_json::Value>(&jwt_payload_decoded) {
            Ok(value) => value.get("name").and_then(|v| v.as_str().map(|s| s.to_string())).unwrap_or_default(),
            Err(_) => return Err(Status::internal("Failed to decode JWT payload")),
        };

        let entregas = dados.entregas;

        let mut new_entregas: IndexMap<String, Vec<Value>> = IndexMap::new();

        let old_entregas = sqlx::query("SELECT entregas FROM viagens WHERE id = $1")
            .bind(dados.id_viagem)
            .fetch_one(&self.new_pool)
            .await
            .map_err(|e| {
                eprintln!("Database error: {:?}", e);
                Status::internal("Failed to fetch data")
            })?;

        for entrega in &entregas {
            let nf = entrega.nf.clone();
            let status = entrega.status;
            let data_entrega: i64 = if entrega.data_entrega == 0 { 0 } else { entrega.data_entrega };
            let endereco: String = if entrega.endereco.is_empty() { "".to_string() } else { entrega.endereco.clone() };
            let idFilial: String = if entrega.id_filial.is_empty() { "".to_string() } else { entrega.id_filial.clone() };
            let n_serie: i32 = if entrega.n_serie == 0 { 0 } else { entrega.n_serie };
            let data_prevista: i64 = if entrega.data_prevista == 0 { 0 } else { entrega.data_prevista };

            let old_entregas_json: Value = old_entregas.try_get("entregas").map_err(|_| Status::internal("Failed to parse entregas"))?;
            if let Some(old_entregas_map) = old_entregas_json.as_object() {
                if let Some(old_entrega_info) = old_entregas_map.get(&nf) {
                    if let Some(old_status) = old_entrega_info.get(0).and_then(|v| v.as_i64()) {
                        if old_status == 0 && (status == 1 || status == 2) {
                            let nf_int = nf.parse::<i32>().unwrap_or_default();
                            if n_serie == 0 || idFilial.is_empty() || idFilial == "0" {
                                continue;
                            }

                            let cd_sm = sqlx::query("SELECT id_sm FROM viagens WHERE entregas::jsonb ? $1")
                                .bind(&nf)
                                .fetch_one(&self.new_pool)
                                .await
                                .unwrap()
                                .get::<i64, _>("id_sm");
                
                            sqlx::query("INSERT INTO notas_webhook (nf, data_entrega, status, cadastro, id_filial, n_serie,id_sm) VALUES ($1, to_timestamp($2), $3, now(), $4, $5, $6)")
                                .bind(nf_int)
                                .bind(data_entrega)
                                .bind(status)
                                .bind(&idFilial)
                                .bind(n_serie)
                                .bind(cd_sm)
                                .execute(&self.new_pool)
                                .await
                                .map_err(|e| {
                                    eprintln!("Database error: {:?}", e);
                                    Status::internal("Failed to insert data")
                                })?;
                        }
                    }
                }
            }

            // panic!("entregas: {:?}", old_entregas_json);
            new_entregas.insert(nf, vec![status.into(), data_entrega.into(), endereco.into(), idFilial.into(), n_serie.into(), data_prevista.into()]);
        }

        let update = sqlx::query("UPDATE viagens SET entregas = $1::json WHERE id = $2")
            .bind(serde_json::to_string(&new_entregas).unwrap_or_default())
            .bind(dados.id_viagem)
            .execute(&self.new_pool)
            .await
            .map_err(|e| {
                eprintln!("Database error: {:?}", e);
                Status::internal("Failed to update data")
            })?;

        let _acao = format!("Entregas atualizadas: {:?}", new_entregas);

        //log 
        sqlx::query("INSERT INTO log_viagens (viagem_id, data_alteracao,acao,usuario) VALUES ($1, now() AT TIME ZONE 'America/Sao_Paulo' , $2, $3)")
            .bind(dados.id_viagem)
            .bind(&_acao)
            .bind(format!("{} ({})", jwt_name, jwt_email))
            .execute(&self.new_pool)
            .await
            .map_err(|e| {
                eprintln!("Database error: {:?}", e);
                Status::internal("Failed to insert log data")
            })?;

        if update.rows_affected() == 0 {
            return Err(Status::not_found("Entrega não encontrada"));
        }

        return Ok(Response::new(DefaultResponse {
            response: "Entrega Atualizada. ID:".to_string() + &dados.id_viagem.to_string(),
        }));

    }

    async fn editar_entregas_cadastradas(&self, request: Request<EntregasEdit>) -> Result<Response<DefaultResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let jwt_parts = token.split('.').collect::<Vec<&str>>();
        let jwt_payload = jwt_parts.get(1).unwrap();
        let jwt_payload_decoded = STANDARD_NO_PAD.decode(jwt_payload).unwrap();

        let jwt_email = match serde_json::from_slice::<serde_json::Value>(&jwt_payload_decoded) {
            Ok(value) => value.get("email").and_then(|v| v.as_str().map(|s| s.to_string())).unwrap_or_default(),
            Err(_) => return Err(Status::internal("Failed to decode JWT payload")),
        };

        let jwt_name = match serde_json::from_slice::<serde_json::Value>(&jwt_payload_decoded) {
            Ok(value) => value.get("name").and_then(|v| v.as_str().map(|s| s.to_string())).unwrap_or_default(),
            Err(_) => return Err(Status::internal("Failed to decode JWT payload")),
        };

        let mut atualizados: Vec<String> = Vec::new();
        let mut erros: Vec<String> = Vec::new();

        for entrega in &dados.entregas {
            let nf = entrega.nf.clone();
            let status = entrega.status;
            let data_entrega: i64 = if entrega.data_entrega == 0 { 0 } else { entrega.data_entrega };
            let endereco: String = if entrega.endereco.is_empty() { "".to_string() } else { entrega.endereco.clone() };
            let idFilial: String = if entrega.id_filial.is_empty() { "".to_string() } else { entrega.id_filial.clone() };
            let n_serie: i32 = if entrega.n_serie == 0 { 0 } else { entrega.n_serie };
            let data_prevista: i64 = if entrega.data_prevista == 0 { 0 } else { entrega.data_prevista };

            let exist = sqlx::query("SELECT id FROM viagens WHERE entregas::jsonb ? $1")
                .bind(&nf)
                .fetch_one(&self.new_pool)
                .await;

            if let Err(sqlx::Error::RowNotFound) = exist {
                erros.push(format!("Entrega não encontrada. NF: {}", nf));
                continue;
            }

            let exist = exist.map_err(|e| {
                eprintln!("Database error: {:?}", e);
                Status::internal("Failed to fetch data")
            })?;

            if exist.is_empty() {
                erros.push(format!("Entrega não encontrada. NF: {}", nf));
                continue;
            }

            let old_entregas = sqlx::query("SELECT entregas FROM viagens WHERE id = $1")
                .bind(dados.id_viagem)
                .fetch_one(&self.new_pool)
                .await
                .map_err(|e| {
                    eprintln!("Database error: {:?}", e);
                    Status::internal("Failed to fetch data")
                })?;

            let old_entregas_json: Value = old_entregas.try_get("entregas").map_err(|_| Status::internal("Failed to parse entregas"))?;
            let mut old_entregas_map: IndexMap<String, Vec<Value>> = serde_json::from_value(old_entregas_json.clone()).unwrap_or_default();

            if let Some(entrega_info) = old_entregas_map.get_mut(&nf) {
                // Expanda o vetor para garantir que ele tenha pelo menos 6 índices
                while entrega_info.len() < 6 {
                    entrega_info.push(Value::Null); // Adicione valores padrão (aqui, `Value::Null`)
                }
            
                // Atualize os valores nos índices apropriados
                entrega_info[0] = status.into();
                entrega_info[1] = data_entrega.into();
                entrega_info[2] = endereco.into();
                entrega_info[3] = idFilial.clone().into();
                entrega_info[4] = n_serie.into();
                entrega_info[5] = data_prevista.into();
            }

            let updated_entregas_json: String = serde_json::to_string(&old_entregas_map).unwrap_or_default();

            // se nada mudou
            if updated_entregas_json == old_entregas_json.clone().to_string() {
                erros.push(format!("Entrega não mudou. NF: {}", nf));
                continue;
            }

            sqlx::query("UPDATE viagens SET entregas = $1::json WHERE id = $2")
                .bind(&updated_entregas_json)
                .bind(dados.id_viagem)
                .execute(&self.new_pool)
                .await
                .map_err(|e| {
                    eprintln!("Database error: {:?}", e);
                    Status::internal("Failed to update data")
                })?;

            atualizados.push(format!("Entrega Atualizada. NF: {}", nf));

            if n_serie == 0 || idFilial.is_empty() || idFilial == "0" {
                continue;
            }

            if status == 1 || status == 2 {
                let nf_int = nf.parse::<i32>().unwrap_or_default();

                let cd_sm = sqlx::query("SELECT id_sm FROM viagens WHERE entregas::jsonb ? $1")
                    .bind(&nf)
                    .fetch_one(&self.new_pool)
                    .await
                    .unwrap()
                    .get::<i64, _>("id_sm");

                sqlx::query("INSERT INTO notas_webhook (nf, data_entrega, status, cadastro,id_filial,n_serie, id_sm) VALUES ($1, to_timestamp($2), $3, now(),$4,$5, $6)")
                    .bind(nf_int)
                    .bind(data_entrega)
                    .bind(status)
                    .bind(idFilial)
                    .bind(n_serie)
                    .bind(cd_sm)
                    .execute(&self.new_pool)
                    .await
                    .map_err(|e| {
                        eprintln!("Database error: {:?}", e);
                        Status::internal("Failed to insert data")
                })?;
            }

        }

        //log 
        let _acao = format!("Entregas atualizadas: {:?}", atualizados);

        sqlx::query("INSERT INTO log_viagens (viagem_id, data_alteracao, acao, usuario) VALUES ($1, now() AT TIME ZONE 'America/Sao_Paulo', $2, $3)")
            .bind(dados.id_viagem)
            .bind(&_acao)
            .bind(format!("{} ({})", jwt_name, jwt_email))
            .execute(&self.new_pool)
            .await
            .map_err(|e| {
                eprintln!("Database error: {:?}", e);
                Status::internal("Failed to insert log data")
            })?;

        return Ok(Response::new(DefaultResponse {
            response: atualizados.join(", ") + &erros.join(", "),
        }));

    }

    async fn editar_viagem(&self, request: Request<ViagemEdit>) -> Result<Response<DefaultResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let jwt_parts = token.split('.').collect::<Vec<&str>>();
        let jwt_payload = jwt_parts.get(1).unwrap();
        let jwt_payload_decoded = STANDARD_NO_PAD.decode(jwt_payload).unwrap();

        let jwt_email = match serde_json::from_slice::<serde_json::Value>(&jwt_payload_decoded) {
            Ok(value) => value.get("email").and_then(|v| v.as_str().map(|s| s.to_string())).unwrap_or_default(),
            Err(_) => return Err(Status::internal("Failed to decode JWT payload")),
        };

        let jwt_name = match serde_json::from_slice::<serde_json::Value>(&jwt_payload_decoded) {
            Ok(value) => value.get("name").and_then(|v| v.as_str().map(|s| s.to_string())).unwrap_or_default(),
            Err(_) => return Err(Status::internal("Failed to decode JWT payload")),
        };

        let mut erros: Vec<String> = Vec::new();

        for viagem in dados.viagens {
            let mut update_data = Vec::new();

            let id_viagem = if viagem.id_viagem != 0 {
                Some(viagem.id_viagem)
            } else {
                continue;
            };
                
            if !viagem.placa.is_empty() && viagem.id_equipamento != 0 {
                update_data.push(format!("placa = '{}', id_equipamento = {}", viagem.placa, viagem.id_equipamento));
            };

            if viagem.inicio_viagem != 0 {
                update_data.push(format!("inicio_viagem = to_timestamp({})", viagem.inicio_viagem));
            };

            if viagem.fim_viagem != 0 {
                update_data.push(format!("fim_viagem = to_timestamp({})", viagem.fim_viagem));
            };

            if viagem.inicio_previsto != 0 {
                update_data.push(format!("inicio_previsto = to_timestamp({})", viagem.inicio_previsto));
            };

            if viagem.fim_previsto != 0 {
                update_data.push(format!("fim_previsto = to_timestamp({})", viagem.fim_previsto));
            };

            let query = format!(
                "UPDATE viagens SET {} WHERE id = {}",
                update_data.join(", "),
                id_viagem.unwrap()
            );

            let update = sqlx::query(&query)
                .execute(&self.new_pool)
                .await
                .map_err(|e| {
                    eprintln!("Database error: {:?}", e);
                    Status::internal("Failed to update data")
                })?;

            if update.rows_affected() == 0 {
                erros.push(format!("Nenhuma viagem atualizada para ID: {}", id_viagem.unwrap()));
            } else {
                //log
                let _acao = format!("Viagem atualizada: {:?}", viagem);
                sqlx::query("INSERT INTO log_viagens (viagem_id, data_alteracao, acao, usuario) VALUES ($1, now() AT TIME ZONE 'America/Sao_Paulo', $2, $3)")
                    .bind(id_viagem.unwrap())
                    .bind(&_acao)
                    .bind(format!("{} ({})", jwt_name, jwt_email))
                    .execute(&self.new_pool)
                    .await
                    .map_err(|e| {
                        eprintln!("Database error: {:?}", e);
                        Status::internal("Failed to insert log data")
                    })?;

                erros.push(format!("Viagem Atualizada. ID: {}", id_viagem.unwrap()));
            }
        }

        return Ok(Response::new(DefaultResponse {
            response: erros.join(", "),
        }));
    }

    async fn sm_pendente(&self, request: Request<GetPermission>) -> Result<Response<SmPendenteResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let row = sqlx::query("SELECT id, dados, EXTRACT(epoch FROM cadastro)::int as cadastro
            FROM sm_pendentes WHERE ativado = false")
            .fetch_all(&self.new_pool)
            .await
            .map_err(|_| Status::internal("Failed to fetch data"))?;

        // if row.is_empty() {
        //     return Err(Status::not_found("Sem dados"));
        // }

        let response: Result<Vec<SmPendente>, Status> = row.iter().map(|row| {
            let dados_raw: serde_json::Value = row.get("dados");
            let dados = serde_json::from_value::<IndexMap<String, String>>(dados_raw).unwrap();
            Ok(SmPendente {
                id_pendente: row.get::<i32, _>("id"),
                dados: serde_json::to_string(&dados).unwrap_or_default(),
                cadastro: row.get::<i32, _>("cadastro") as i64,
            })
        }).collect();

        let response = response?;

        Ok(Response::new(SmPendenteResponse { data: response }))
    }

    async fn cancela_sm_pendente(&self, request: Request<Id>) -> Result<Response<()>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        sqlx::query("DELETE FROM sm_pendentes WHERE id = $1")
            .bind(dados.id)
            .execute(&self.new_pool)
            .await
            .map_err(|e| {
                eprintln!("Database error: {:?}", e);
                Status::internal("Failed to delete data")
            })?;

        Ok(Response::new(()))
    }

    async fn buscar_alertas(&self, request: Request<PeriodAlert>) -> Result<Response<AlertaResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let date_start = dados.data_inicio;
        let date_end = dados.data_fim;
        let placa_recived = dados.placa;

        if date_start == 0 || date_end == 0 {
            return Err(Status::invalid_argument("Invalid date"));
        }

        let row = if placa_recived.is_empty() {
            sqlx::query("SELECT alertas.id_veiculo, tipo_alerta, alertas.placa, id_alerta, EXTRACT(epoch FROM cadastro AT TIME ZONE 'America/Sao_Paulo')::int AS cadastro,EXTRACT(epoch FROM data_posicao AT TIME ZONE 'America/Sao_Paulo')::int AS data_posicao, CASE WHEN configuracao.pesado = true THEN 1 ELSE 0 END as tipo_veiculo
            FROM alertas 
            LEFT JOIN configuracao ON alertas.id_veiculo = configuracao.id_veiculo
            WHERE cadastro BETWEEN to_timestamp($1) AND to_timestamp($2)")
            .bind(date_start)
            .bind(date_end)
            .fetch_all(&self.new_pool)
            .await
            .map_err(|e| {
                eprintln!("Database error: {:?}", e);
                Status::internal("Failed to fetch data")
            })?
        } else {
            sqlx::query("SELECT alertas.id_veiculo, tipo_alerta, alertas.placa, id_alerta, EXTRACT(epoch FROM cadastro AT TIME ZONE 'America/Sao_Paulo')::int AS cadastro,EXTRACT(epoch FROM data_posicao AT TIME ZONE 'America/Sao_Paulo')::int AS data_posicao,CASE WHEN configuracao.pesado = true THEN 1 ELSE 0 END as tipo_veiculo
            FROM alertas 
            LEFT JOIN configuracao ON alertas.id_veiculo = configuracao.id_veiculo
            WHERE alertas.placa = $1 AND alertas.cadastro BETWEEN to_timestamp($2) AND to_timestamp($3)")
            .bind(placa_recived)
            .bind(date_start)
            .bind(date_end)
            .fetch_all(&self.new_pool)
            .await
            .map_err(|e| {
                eprintln!("Database error: {:?}", e);
                Status::internal("Failed to fetch data")
            })?
        };

        // if row.is_empty() {
        //     return Err(Status::not_found("Sem dados"));
        // }

        let response: Result<Vec<Alerta>, Status> = row.iter().map(|row| {
            Ok(Alerta {
                id_veiculo: row.get::<i64, _>("id_veiculo"),
                tipo_alerta: row.get::<String, _>("tipo_alerta"),
                id_alerta: row.get::<i16, _>("id_alerta") as i32,
                cadastro: row.get::<i32, _>("cadastro") as i64,
                placa: row.get::<Option<String>, _>("placa").unwrap_or_default(),
                tipo_veiculo: row.get::<i32, _>("tipo_veiculo"),
                data_posicao: row.get::<Option<i32>, _>("data_posicao").unwrap_or_default() as i64,
            })
        }).collect();

        let response = response?;

        Ok(Response::new(AlertaResponse { data: response }))

    }

    async fn buscar_placas (&self, request: Request<GetPermission>) -> Result<Response<PlacasCadastroResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let row = sqlx::query!(r#"
            SELECT distinct(placa),
            id_equipamento
            FROM last_position 
            WHERE id_sistema = 17 
            AND id_equipamento IN (
                SELECT id_veiculo 
                FROM sascar_veiculos 
                WHERE id_cliente = 404749
            ) order by placa"#)
        .fetch_all(&self.pool)
        .await
        .map_err(|_| Status::internal("Failed to fetch data"))?;

        // if row.is_empty() {
        //     return Err(Status::not_found("Sem dados"));
        // }

        let response: Result<Vec<PlacasCadastro>, Status> = row.iter().map(|row| {
            Ok(PlacasCadastro {
                placa: row.placa.clone().unwrap_or_default(),
                id_equipamento: row.id_equipamento,
            })
        }).collect();

        let response = response?;

        Ok(Response::new(PlacasCadastroResponse { data: response }))

    }

    async fn buscar_horarios(&self, request: Request<GetPermission>) -> Result<Response<SelectHorarioResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Err(Status::permission_denied("Sem permissão"));
        }

        let row = sqlx::query("SELECT placa,
            CASE WHEN pesado = true THEN 1 ELSE 0 END as pesado,
            EXTRACT(EPOCH FROM \"0\"[1])::BIGINT as domingo_inicio,EXTRACT(EPOCH FROM \"0\"[2])::BIGINT as domingo_fim,
            EXTRACT(EPOCH FROM \"1\"[1])::BIGINT as segunda_inicio,EXTRACT(EPOCH FROM \"1\"[2])::BIGINT as segunda_fim,
            EXTRACT(EPOCH FROM \"2\"[1])::BIGINT as terca_inicio,EXTRACT(EPOCH FROM \"2\"[2])::BIGINT as terca_fim,
            EXTRACT(EPOCH FROM \"3\"[1])::BIGINT as quarta_inicio,EXTRACT(EPOCH FROM \"3\"[2])::BIGINT as quarta_fim,
            EXTRACT(EPOCH FROM \"4\"[1])::BIGINT as quinta_inicio,EXTRACT(EPOCH FROM \"4\"[2])::BIGINT as quinta_fim,
            EXTRACT(EPOCH FROM \"5\"[1])::BIGINT as sexta_inicio,EXTRACT(EPOCH FROM \"5\"[2])::BIGINT as sexta_fim,
            EXTRACT(EPOCH FROM \"6\"[1])::BIGINT as sabado_inicio,EXTRACT(EPOCH FROM \"6\"[2])::BIGINT as sabado_fim,
            id_veiculo
            FROM configuracao
            ORDER BY placa")
        .fetch_all(&self.new_pool)
        .await
        .map_err(|_| Status::internal("Failed to fetch data"))?;

        // if row.is_empty() {
        //     return Err(Status::not_found("Sem dados"));
        // }

        let response: Result<Vec<SelectHorario>, Status> = row.iter().map(|row| {
            Ok(SelectHorario {
                placa: row.try_get::<Option<String>, _>("placa").unwrap_or(None).unwrap_or_default(),
                tipo_veiculo: row.get::<i32, _>("pesado"),
                datas_horario: Some(DatasHorario {
                    domingo_inicio: row.try_get::<Option<i64>, _>("domingo_inicio").unwrap_or(None).unwrap_or(0),
                    domingo_fim: row.try_get::<Option<i64>, _>("domingo_fim").unwrap_or(None).unwrap_or(0),
                    segunda_inicio: row.try_get::<Option<i64>, _>("segunda_inicio").unwrap_or(None).unwrap_or(0),
                    segunda_fim: row.try_get::<Option<i64>, _>("segunda_fim").unwrap_or(None).unwrap_or(0),
                    terca_inicio: row.try_get::<Option<i64>, _>("terca_inicio").unwrap_or(None).unwrap_or(0),
                    terca_fim: row.try_get::<Option<i64>, _>("terca_fim").unwrap_or(None).unwrap_or(0),
                    quarta_inicio: row.try_get::<Option<i64>, _>("quarta_inicio").unwrap_or(None).unwrap_or(0),
                    quarta_fim: row.try_get::<Option<i64>, _>("quarta_fim").unwrap_or(None).unwrap_or(0),
                    quinta_inicio: row.try_get::<Option<i64>, _>("quinta_inicio").unwrap_or(None).unwrap_or(0),
                    quinta_fim: row.try_get::<Option<i64>, _>("quinta_fim").unwrap_or(None).unwrap_or(0),
                    sexta_inicio: row.try_get::<Option<i64>, _>("sexta_inicio").unwrap_or(None).unwrap_or(0),
                    sexta_fim: row.try_get::<Option<i64>, _>("sexta_fim").unwrap_or(None).unwrap_or(0),
                    sabado_inicio: row.try_get::<Option<i64>, _>("sabado_inicio").unwrap_or(None).unwrap_or(0),
                    sabado_fim: row.try_get::<Option<i64>, _>("sabado_fim").unwrap_or(None).unwrap_or(0),
                }),
                id_veiculo: row.get::<i32, _>("id_veiculo"),
            })
        }).collect();

        let response = response?;

        Ok(Response::new(SelectHorarioResponse { data: response }))

    }

    async fn cadastrar_horario(&self, request: Request<HorarioRequest>) -> Result<Response<DefaultResponse>, Status> {
        let metadata = request.metadata().clone();
        let dados = request.into_inner();
        let token = match extract_token(&metadata) {
            Some(token) => token,
            None => return Err(Status::unauthenticated("Token não informado")),
        };

        let mut perm_client = permission_client().await?;

        if !check_permission(&mut perm_client, &token, dados.id_cliente, dados.id_empresa, 14, 1).await? {
            return Ok(Response::new(DefaultResponse { response: "Sem permissão".to_string() }));
        }

        let mut erros = Vec::new();

        for horario in dados.data {

            if horario.id_veiculo == 0 {
                return Ok(Response::new(DefaultResponse { response: "ID do veículo não informado".to_string() }));
            }

            if horario.placa.is_empty() {
                return Ok(Response::new(DefaultResponse { response: "Placa não informada".to_string() }));
            }

            let domingo = horario.domingo.unwrap_or_default();
            let segunda = horario.segunda.unwrap_or_default();
            let terca = horario.terca.unwrap_or_default();
            let quarta = horario.quarta.unwrap_or_default();
            let quinta = horario.quinta.unwrap_or_default();
            let sexta = horario.sexta.unwrap_or_default();
            let sabado = horario.sabado.unwrap_or_default();

            let tipo_veiculo: bool = if horario.tipo_veiculo == 1 { true } else { false };

            let row = sqlx::query("INSERT INTO configuracao (
                placa,
                \"0\"[1],\"0\"[2],
                \"1\"[1],\"1\"[2],
                \"2\"[1],\"2\"[2],
                \"3\"[1],\"3\"[2],
                \"4\"[1],\"4\"[2],
                \"5\"[1],\"5\"[2],
                \"6\"[1],\"6\"[2],
                pesado,
                id_veiculo
                ) VALUES (
                    $1,
                    to_timestamp($2),to_timestamp($3),
                    to_timestamp($4),to_timestamp($5),
                    to_timestamp($6),to_timestamp($7),
                    to_timestamp($8),to_timestamp($9),
                    to_timestamp($10),to_timestamp($11),
                    to_timestamp($12),to_timestamp($13),
                    to_timestamp($14),to_timestamp($15),
                    $16,
                    $17)
                ON CONFLICT (id_veiculo) DO UPDATE SET (
                    \"0\"[1],\"0\"[2],
                    \"1\"[1],\"1\"[2],
                    \"2\"[1],\"2\"[2],
                    \"3\"[1],\"3\"[2],
                    \"4\"[1],\"4\"[2],
                    \"5\"[1],\"5\"[2],
                    \"6\"[1],\"6\"[2],
                    pesado,
                    id_veiculo
                ) = (
                    to_timestamp($2),to_timestamp($3),
                    to_timestamp($4),to_timestamp($5),
                    to_timestamp($6),to_timestamp($7),
                    to_timestamp($8),to_timestamp($9),
                    to_timestamp($10),to_timestamp($11),
                    to_timestamp($12),to_timestamp($13),
                    to_timestamp($14),to_timestamp($15),
                    $16,
                    $17)")
            .bind(horario.placa.clone())
            .bind(if domingo.inicio == 0 { None } else { Some(domingo.inicio) })
            .bind(if domingo.fim == 0 { None } else { Some(domingo.fim) })
            .bind(if segunda.inicio == 0 { None } else { Some(segunda.inicio) })
            .bind(if segunda.fim == 0 { None } else { Some(segunda.fim) })
            .bind(if terca.inicio == 0 { None } else { Some(terca.inicio) })
            .bind(if terca.fim == 0 { None } else { Some(terca.fim) })
            .bind(if quarta.inicio == 0 { None } else { Some(quarta.inicio) })
            .bind(if quarta.fim == 0 { None } else { Some(quarta.fim) })
            .bind(if quinta.inicio == 0 { None } else { Some(quinta.inicio) })
            .bind(if quinta.fim == 0 { None } else { Some(quinta.fim) })
            .bind(if sexta.inicio == 0 { None } else { Some(sexta.inicio) })
            .bind(if sexta.fim == 0 { None } else { Some(sexta.fim) })
            .bind(if sabado.inicio == 0 { None } else { Some(sabado.inicio) })
            .bind(if sabado.fim == 0 { None } else { Some(sabado.fim) })
            .bind(tipo_veiculo)
            .bind(horario.id_veiculo)
            .execute(&self.new_pool)
            .await
            .map_err(|e| {
                eprintln!("Failed to insert data: {:?}", e);
                Status::internal("Failed to insert data")
            })?;

            if row.rows_affected() == 0 {
                erros.push(horario.placa);
            }
        };

        if !erros.is_empty() {
            return Ok(Response::new(DefaultResponse { response: format!("Erro ao cadastrar: {:?}", erros) }));
        }

        Ok(Response::new(DefaultResponse { response: "Sucesso".to_string() }))
    }
}