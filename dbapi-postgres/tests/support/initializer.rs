//! Read the first initializer preparation without assuming TCP packet boundaries.
use tokio::{io::AsyncReadExt as _, net::TcpStream};

pub(super) async fn read_initializer(socket: &mut TcpStream) {
    // The standard_conforming_strings check precedes set_config. The driver
    // waits for a prepare response before it can send the latter query.
    for expected in *b"PDS" {
        assert_eq!(socket.read_u8().await.unwrap(), expected);
        let len = socket.read_u32().await.unwrap();
        assert!((4..=4096).contains(&len));
        let mut body = vec![0; len as usize - 4];
        socket.read_exact(&mut body).await.unwrap();
        match expected {
            b'P' => {
                let mut fields = body.split(|byte| *byte == 0);
                let _name = fields.next().unwrap();
                assert_eq!(
                    fields.next().unwrap(),
                    b"SELECT pg_catalog.current_setting('standard_conforming_strings') = 'on'"
                );
            }
            b'D' => assert_eq!(body[0], b'S'),
            b'S' => assert!(body.is_empty()),
            _ => unreachable!(),
        }
    }
}
