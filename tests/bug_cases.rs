use queue_file::QueueFile;

#[test]
fn reopen_bigger_capacity_wrong_file_len() {
    let path = auto_delete_path::AutoDeletePath::temp();

    {
        let qf = QueueFile::with_capacity(&path, 1024 * 5).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), qf.file_len());
    }

    let qf = QueueFile::with_capacity(&path, 1024 * 6).unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().len(), qf.file_len());
}

#[test]
fn transfer_expand_invalid_file_len() {
    let path = auto_delete_path::AutoDeletePath::temp();
    let mut qf = QueueFile::with_capacity(path, 32 + (4 + 1) * 3).unwrap();

    qf.add_n([&[1], &[2], &[3]]).unwrap();
    qf.remove_n(2).unwrap();
    qf.add_n([&[1]]).unwrap();

    qf.add_n([&[2], &[4]]).unwrap();

    assert_eq!(qf.iter().map(|v| v[0]).collect::<Vec<_>>(), vec![3, 1, 2, 4]);
}

#[test]
fn into_inner_file_flushes_deferred_header_safely() {
    let path = auto_delete_path::AutoDeletePath::temp();
    let mut qf = QueueFile::open(&path).unwrap();
    qf.set_skip_write_header_on_add(true);
    qf.add(b"abc").unwrap();

    let file = qf.into_inner_file().unwrap();
    drop(file);

    let reopened = QueueFile::open(&path).unwrap();
    assert_eq!(reopened.iter().collect::<Vec<_>>(), vec![b"abc".to_vec()]);
}

#[test]
fn clear_after_growth_keeps_the_file_openable() {
    let path = auto_delete_path::AutoDeletePath::temp();

    {
        let mut qf = QueueFile::open(&path).unwrap();
        for _ in 0..10 {
            qf.add(&[1u8; 1000]).unwrap();
        }
        assert!(qf.file_len() > 8192);
        qf.clear().unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), qf.file_len());
    }

    let mut qf = QueueFile::open(&path).unwrap();
    assert!(qf.is_empty());
    qf.add(b"after").unwrap();
    assert_eq!(qf.iter().collect::<Vec<_>>(), vec![b"after".to_vec()]);
}

#[test]
fn remove_all_after_growth_keeps_legacy_file_openable() {
    let path = auto_delete_path::AutoDeletePath::temp();

    {
        let mut qf = QueueFile::open_legacy(&path).unwrap();
        for _ in 0..6 {
            qf.add(&[2u8; 1000]).unwrap();
        }
        assert!(qf.file_len() > 4096);
        qf.remove_n(6).unwrap();
    }

    assert!(QueueFile::open_legacy(&path).unwrap().is_empty());
}
