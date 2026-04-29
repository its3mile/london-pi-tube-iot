use chrono::Utc;
use mqtt5::MqttClient;
use mqtt5::broker::MqttBroker;
use reqwest;
use serde::{Deserialize, Serialize};
use serde_json;
use std::vec::Vec;
use tokio::task;
use tokio::time::{sleep, Duration};

const TFL_HTTP_PROXY_ADDR: &str = "https://api.tfl.gov.uk";
const TFL_PRIMARY_API_KEY: &str = "cfe6b5e658a04cc2b6af19ea7b49578c";
const TFL_STATION_NAME: &str = "East Putney Underground Station";
const TFL_LINE_NAME: &str = "district";
const TFL_LINE_DIRECTION: &str = "Eastbound";

async fn get_station_id() -> Result<(String, String), Box<dyn std::error::Error>> {
    let search_url = format!(
        "{}/StopPoint/Search?query={}&modes={}&lines={}&maxResults={}&api_key={}",
        TFL_HTTP_PROXY_ADDR, TFL_STATION_NAME, "tube", TFL_LINE_NAME, "1", TFL_PRIMARY_API_KEY
    );
    let search_response = reqwest::get(search_url)
        .await?
        .json::<ApiResponseSearch>()
        .await?;

    Ok((
        search_response.matches[0].id.clone(),
        search_response.matches[0].name.clone(),
    ))
}

async fn get_predictions(
    station_id: &String,
) -> Result<Vec<ApiResponsePrediction>, Box<dyn std::error::Error>> {
    let prediction_url = format!(
        "{}/StopPoint/{}/Arrivals?api_key={}",
        TFL_HTTP_PROXY_ADDR, station_id, TFL_PRIMARY_API_KEY
    );
    let mut predictions = reqwest::get(prediction_url)
        .await?
        .json::<Vec<ApiResponsePrediction>>()
        .await?;
    predictions.retain(|x| x.platform_name.contains(TFL_LINE_DIRECTION));
    predictions.sort_by(|x, y| x.time_to_station.cmp(&y.time_to_station));
    predictions.truncate(3);

    Ok(predictions)
}

async fn get_status() -> Result<ApiResponseStatus, Box<dyn std::error::Error>> {
    let status_url = format!(
        "{}/Line/{}/Status?api_key={}",
        TFL_HTTP_PROXY_ADDR, TFL_LINE_NAME, TFL_PRIMARY_API_KEY
    );
    let mut status = reqwest::get(status_url)
        .await?
        .json::<Vec<ApiResponseStatus>>()
        .await?;

    Ok(status.pop().unwrap())
}

async fn get_crowding(
    station_id: &String,
) -> Result<ApiResponseCrowding, Box<dyn std::error::Error>> {
    let crowding_url = format!(
        "{}/Crowding/{}/Live?api_key={}",
        TFL_HTTP_PROXY_ADDR, station_id, TFL_PRIMARY_API_KEY
    );
    let crowding = reqwest::get(crowding_url)
        .await?
        .json::<ApiResponseCrowding>()
        .await?;

    Ok(crowding)
}

fn start_mqtt_broker() -> Result<(), Box<dyn std::error::Error>> {
    task::spawn(async {
        println!("Starting MQTT broker...");
        let mut broker = MqttBroker::bind("0.0.0.0:1883")
            .await
            .expect("Failed to start MQTT broker");
        broker.run().await.expect("Failed to run MQTT broker");
        println!("MQTT broker started successfully");
        println!("MQTT broker running on port 1883");
    });

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    start_mqtt_broker()?;
    let client = MqttClient::new("server");
    client.connect("localhost:1883").await?;

    loop {
        println!("Fetching data from TFL API...");
        println!("-----------------------------------");

        let (station_id, station_name) = get_station_id().await?;
        println!("{:#?}, {:#?}", station_id, station_name);

        let predictions = get_predictions(&station_id).await?;
        println!("{:#?}", predictions);

        let status = get_status().await?;
        println!("{:#?}", status);

        let crowding: ApiResponseCrowding = get_crowding(&station_id).await?;
        println!("{:#?}", crowding);

        let display_message = DisplayMessageBaseV1 {
            version: 1,
            message_time: Utc::now().to_rfc3339(),
            station_info: DisplayMessageStationInfoV1 {
                version: 1,
                station_name: station_name,
                platform_name: TFL_LINE_DIRECTION.to_string(),
                station_crowding: Some(crowding.percentage_of_baseline),
            },
            line_info: DisplayMessageLineInfoV1 {
                version: 1,
                line_name: TFL_LINE_NAME.to_string(),
                line_status: status.line_statuses[0].status_severity_description.clone(),
            },
            prediction_info: predictions
                .iter()
                .map(|p| DisplayMessagePredictionInfoV1 {
                    version: 1,
                    destination_name: p.destination_name.clone(),
                    expected_arrival: p.expected_arrival.clone(),
                })
                .collect(),
        };

        println!("{:#?}", display_message);

        let msg = serde_json::to_string(&display_message)?;

        client.publish("prediction", msg.into_bytes()).await?;

        sleep(Duration::from_secs(30)).await;

    };

}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ApiResponseSearch {
    #[serde(rename = "$type")]
    _type: String,
    query: String,
    total: u32,
    matches: Vec<ApiResponseMatchedStop>,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ApiResponseMatchedStop {
    #[serde(rename = "$type")]
    _type: String,
    id: String,
    name: String,
    // Incomplete implementation, as much of the data is not required
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ApiResponseCrowding {
    data_available: bool,
    percentage_of_baseline: f64,
    // Incomplete implementation, as much of the data is not required
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ApiResponseLineStatus {
    #[serde(rename = "$type")]
    _type: String,
    status_severity_description: String,
    // Incomplete implementation, as much of the data is not required
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ApiResponsePrediction {
    #[serde(rename = "$type")]
    _type: String,
    id: String,
    operation_type: u8,
    vehicle_id: String,
    naptan_id: String,
    station_name: String,
    line_id: String,
    line_name: String,
    platform_name: String,
    direction: String,
    bearing: String,
    destination_naptan_id: String,
    destination_name: String,
    timestamp: String,
    time_to_station: u32,
    current_location: String,
    towards: String,
    expected_arrival: String,
    time_to_live: String,
    mode_name: String,
    timing: ApiResponsePredictionTiming,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ApiResponsePredictionTiming {
    #[serde(rename = "$type")]
    _type: String,
    countdown_server_adjustment: String,
    source: String,
    insert: String,
    read: String,
    sent: String,
    received: String,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ApiResponseStatus {
    #[serde(rename = "$type")]
    _type: String,
    line_statuses: Vec<ApiResponseLineStatus>,
    // Incomplete implementation, as much of the data is not required
}

#[derive(Serialize, Deserialize, Debug)]
struct DisplayMessageBaseV1 {
    version: u8,
    message_time: String, // RFC 3339 and ISO 8601
    station_info: DisplayMessageStationInfoV1,
    line_info: DisplayMessageLineInfoV1,
    prediction_info: Vec<DisplayMessagePredictionInfoV1>,
}

#[derive(Serialize, Deserialize, Debug)]
struct DisplayMessageLineInfoV1 {
    version: u8,
    line_name: String,
    line_status: String,
}

#[derive(Serialize, Deserialize, Debug)]
struct DisplayMessageStationInfoV1 {
    version: u8,
    station_name: String,
    platform_name: String,
    station_crowding: Option<f64>,
}

#[derive(Serialize, Deserialize, Debug)]
struct DisplayMessagePredictionInfoV1 {
    version: u8,
    destination_name: String,
    expected_arrival: String,
}
