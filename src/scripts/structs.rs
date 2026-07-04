use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug)]
pub struct Cliente {
    pub solicitante: String,
    pub email_retorno: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Viagem {
    pub local_origem: String,
    pub local_destino: Vec<String>,
    pub endereco_origem: String,
    pub endereco_destino: Vec<String>,
    pub data_inicio: String,
    pub hora_inicio: String,
    pub data_fim: String,
    pub hora_fim: String,
    pub nf: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Telefone {
    pub tel: Vec<String>,
    pub tipo: Vec<String>,
    pub contato: Vec<String>,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Veiculo {
    pub placa: String,
    pub placa_carreta: Vec<String>,
    pub motorista_cpf: String,
    pub ajudante_cpf: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Carga {
    pub data: String,
    pub valor: f64,
    pub tipo: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Planejamento {
    pub roteiro: Vec<String>,
    pub rota: i32,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Escolta {
    pub agente1: String,
    pub agente2: String,
    pub telefone: String,
    pub nome_empresa: String,
    pub contato_empresa: String,
    pub numero_equipamento: String,
    pub placa: String,
    pub sistema_equipamento: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Isca {
    pub numero_equipamento: String,
    pub tecnologia: String,
    pub marca_equipamento: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Sm {
    pub cliente: Cliente,
    pub viagem: Viagem,
    pub veiculo: Veiculo,
    pub carga: Carga,
}