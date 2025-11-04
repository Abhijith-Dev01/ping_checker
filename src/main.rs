use std::{collections::HashMap, env, fs, process};
use log::{info,warn,error};
use chrono::Utc;
use flexi_logger::{Duplicate, Logger};
use futures::{stream,future::join_all};
use influxdb2::{Client, models::DataPoint};
use serde::Deserialize;
use tokio::{process::Command,time::{sleep,Duration}};

#[derive(Deserialize)]
struct InfluxConfig {
    url: String,
    org: String,
    token: String,
    bucket: String,
}

#[derive(Deserialize)]
struct Config {
    influxdb: InfluxConfig,
    websites: HashMap<String, String>,
}

async fn write_to_influxdb(
    status_map: &HashMap<String, i32>,
    influx: &InfluxConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::new(&influx.url, &influx.org, &influx.token);
    let point: Vec<DataPoint> = status_map
        .iter()
        .map(|(name, status)| {
            DataPoint::builder("website_status")
                .tag("website", name)
                .field("status", *status as i64)
                .timestamp(Utc::now().timestamp_nanos_opt().unwrap())
                .build()
                .unwrap()
        })
        .collect();

    client.write(&influx.bucket, stream::iter(point)).await?;
    println!("All website statuses written to InfluxDB");
    Ok(())
}

#[tokio::main]
async fn main() {
    // Initialize logger
    Logger::try_with_str("info")
        .unwrap()
        .log_to_file(
            flexi_logger::FileSpec::default()
                .directory("/home/abhijith-sony/projects/ping_checker/logs"),
        )
        .duplicate_to_stdout(Duplicate::Info)
        .start()
        .unwrap();

    let args: Vec<String> = env::args().collect();

    if args.len() < 2 {
        eprintln!("Please provide a config JSON file");
        process::exit(1);
    }

    let filename = &args[1];
    println!("Reading file {}", filename);

    let contents = fs::read_to_string(filename).expect("Failed to read the file");
    let config: Config = serde_json::from_str(&contents).expect("Invalid JSON Format");

    loop {
        let mut status_map: HashMap<String, i32> = HashMap::new();

        // ✅ Run all pings concurrently
        let tasks = config.websites.iter().map(|(name, url)| {
            let name = name.clone();
            let url = url.clone();
            tokio::spawn(async move {
                let output = Command::new("ping")
                    .arg("-c")
                    .arg("1")
                    .arg(&url)
                    .output()
                    .await;

                match output {
                    Ok(result) if result.status.success() => {
                        info!("{} is reachable", name);
                        (name, 1)
                    }
                    Ok(_) => {
                        warn!("{} is not reachable", name);
                        (name, 0)
                    }
                    Err(_) => {
                        error!("{} is not reachable", name);
                        (name, 0)
                    }
                }
            })
        }).collect::<Vec<_>>();

        // ✅ Wait for all tasks to finish
        for result in join_all(tasks).await {
            if let Ok((name, status)) = result {
                status_map.insert(name, status);
            }
        }
        println!("\n final connectivity results:{:?}", status_map);
        // for (name,status) in status_map {
        //     // println!("{}->{}",name,status);
        //     if status == 1{
        //         info!("{} is Up",name);
        //     }
        //     else{
        //         warn!("{} is Down",name )
        // }
        // }



        if let Err(e) = write_to_influxdb(&status_map, &config.influxdb).await {
            eprintln!("⚠️ Failed to write to InfluxDB: {}", e);
        }
        println!("⏳ Sleeping for 30 seconds before next check...");
        sleep(Duration::from_secs(30)).await;
    }

    
    
}
