use std::future;

use futures::{executor::LocalPool, task::LocalSpawnExt, StreamExt};
use r2r::{sensor_msgs::msg::{PointCloud2, PointField}, std_msgs::msg::Header, QosProfile};

fn create_test_pointcloud(clock: &mut r2r::Clock, count: u32) -> PointCloud2 {
    let fields = vec![
        PointField {
            name: "x".to_string(),
            offset: 0,
            datatype: 7,
            count: 1,
        },
        PointField {
            name: "y".to_string(),
            offset: 4,
            datatype: 7,
            count: 1,
        },
        PointField {
            name: "z".to_string(),
            offset: 8,
            datatype: 7,
            count: 1,
        },
    ];

    let num_points = 100;
    let mut data = Vec::new();

    for i in 0..num_points {
        data.extend_from_slice(&(i as f32).to_le_bytes());
        data.extend_from_slice(&(i as f32).to_le_bytes());
        data.extend_from_slice(&(i as f32).to_le_bytes());
    }

    let now = clock.get_now().unwrap();

    PointCloud2 {
        header: Header {
            stamp: r2r::builtin_interfaces::msg::Time {
                sec: now.as_secs() as i32,
                nanosec: now.subsec_nanos(),
            },
            frame_id: "base_link".to_string(),
        },
        height: 1,
        width: num_points,
        fields,
        is_bigendian: false,
        point_step: 12,
        row_step: 12 * num_points,
        data,
        is_dense: true,
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctx = r2r::Context::create()?;
    let mut node = r2r::Node::create(ctx, "pointcloud_node", "")?;
    let mut sub = node.subscribe::<PointCloud2>("/input_cloud", QosProfile::default())?;
    let p = node.create_publisher::<PointCloud2>("/filtered_cloud", QosProfile::default())?;
    let p_original = node.create_publisher::<PointCloud2>("/input_cloud", QosProfile::default())?;

    let mut pool = LocalPool::new();
    let spawner = pool.spawner();

    let mut clock = r2r::Clock::create(r2r::ClockType::RosTime)?;
    spawner.spawn_local(async move {
        let mut count = 0;
        loop {
            async_std::task::sleep(std::time::Duration::from_millis(200)).await;

            let cloud = create_test_pointcloud(&mut clock, count);
            p_original.publish(&cloud).unwrap();
            println!("Published test cloud with {} points", cloud.width);

            count += 1;
        }
    })?;

    spawner.spawn_local(async move {
        let mut msg_count: i32 = 0;
        loop {
            match sub.next().await {
                Some(cloud) => {
                    println!("Received cloud {} with {} points", msg_count, cloud.width);
                    let point_index = (msg_count % 100) as usize;
                    let byte_offset = point_index * 12; // 1つのポイントは12バイト (x, y, z各4バイト)
                    
                    if byte_offset + 12 <= cloud.data.len() {
                        // f32値として正しく解析
                        let x_bytes = [
                            cloud.data[byte_offset], 
                            cloud.data[byte_offset + 1], 
                            cloud.data[byte_offset + 2], 
                            cloud.data[byte_offset + 3]
                        ];
                        let y_bytes = [
                            cloud.data[byte_offset + 4], 
                            cloud.data[byte_offset + 5], 
                            cloud.data[byte_offset + 6], 
                            cloud.data[byte_offset + 7]
                        ];
                        let z_bytes = [
                            cloud.data[byte_offset + 8], 
                            cloud.data[byte_offset + 9], 
                            cloud.data[byte_offset + 10], 
                            cloud.data[byte_offset + 11]
                        ];
                        
                        let x = f32::from_le_bytes(x_bytes);
                        let y = f32::from_le_bytes(y_bytes);
                        let z = f32::from_le_bytes(z_bytes);
                        
                        println!("Point {}: x: {:.2}, y: {:.2}, z: {:.2}", point_index, x, y, z);
                    } else {
                        println!("Point {} is out of bounds", point_index);
                    }   
                }
                None => break,
            }
            msg_count += 1;
        }
    })?;

    let sub2 = node.subscribe::<PointCloud2>("/filtered_cloud", QosProfile::default())?;
    spawner.spawn_local(async move {
        sub2.for_each(|cloud| {
            let num_points = cloud.width * cloud.height;
            println!("Filtered cloud has {} points", num_points);
            future::ready(())
        })
        .await
    })?;

    loop {
        node.spin_once(std::time::Duration::from_millis(100));
        pool.run_until_stalled();
    }
}
