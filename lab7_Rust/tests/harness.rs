use std::process::{Command, Output};

fn invoke(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_harness"))
        .args(args)
        .output()
        .unwrap()
}

fn success(args: &[&str]) -> String {
    let output = invoke(args);
    assert!(
        output.status.success(),
        "harness {args:?}: код {:?}, stderr={}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty(), "harness {args:?}: лишний stderr");
    let text = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        text.lines().count(),
        1,
        "harness {args:?}: не одна строка: {text:?}"
    );
    assert!(
        text.ends_with('\n'),
        "harness {args:?}: нет финального перевода строки"
    );
    let line = text.trim_end();
    assert!(
        line.starts_with('{') && line.ends_with('}'),
        "harness {args:?}: не JSON-объект"
    );
    text
}

fn failure(args: &[&str]) {
    let output = invoke(args);
    assert!(
        !output.status.success(),
        "harness {args:?}: ожидалась ошибка"
    );
    assert!(
        output.stdout.is_empty(),
        "harness {args:?}: stdout при ошибке не пуст"
    );
    assert!(
        !output.stderr.is_empty(),
        "harness {args:?}: stderr при ошибке пуст"
    );
}

fn number(json: &str, field: &str) -> u64 {
    let marker = format!("\"{field}\":");
    let tail = json.split_once(&marker).unwrap().1;
    let end = tail.find([',', '}']).unwrap();
    tail[..end].parse().unwrap()
}

fn boolean(json: &str, field: &str) -> bool {
    let marker = format!("\"{field}\":");
    let tail = json.split_once(&marker).unwrap().1;
    tail.starts_with("true")
}

#[test]
fn info_and_all_commands_emit_single_json_lines() {
    let info = success(&["info"]);
    assert_eq!(number(&info, "lab"), 7);
    assert!(info.contains("\"language\":\"rust\""));
    assert!(info.contains("\"schedules\":[\"static\",\"dynamic\",\"guided\"]"));

    for (command, checksum) in [
        ("map", 2_188_655_159_847_384_115),
        ("skew", 1_350_831_451_508_887_918),
    ] {
        for schedule in ["static", "dynamic", "guided"] {
            let json = success(&[command, "7", "8", schedule]);
            assert_eq!(number(&json, "checksum"), checksum);
            assert_eq!(number(&json, "expected"), checksum);
            assert_eq!(number(&json, "elements"), 7);
            assert_eq!(number(&json, "threads"), 8);
            assert!(json.contains(&format!("\"schedule\":\"{schedule}\"")));
            assert!(number(&json, "max_items") <= 7);
        }
    }
    let stress = success(&["stress", "7", "8"]);
    assert_eq!(number(&stress, "checksum"), 2_188_655_159_847_384_115);
    assert!(stress.contains("\"schedule\":\"static\""));

    let reference = success(&["reference", "7"]);
    assert_eq!(number(&reference, "checksum"), 2_188_655_159_847_384_115);
    assert!(!boolean(&reference, "skew"));
    let reference_skew = success(&["reference", "7", "skew"]);
    assert_eq!(
        number(&reference_skew, "checksum"),
        1_350_831_451_508_887_918
    );
    assert!(boolean(&reference_skew, "skew"));

    let speedup = success(&["speedup", "1000", "3"]);
    assert!(boolean(&speedup, "checksums_match"));
    assert!(speedup.contains("\"one_thread_sec\":"));
    assert!(speedup.contains("\"many_threads_sec\":"));
    assert!(speedup.contains("\"speedup\":"));

    for schedule in ["static", "dynamic", "guided"] {
        let bench = success(&["bench", "1000", "3", schedule]);
        assert_eq!(number(&bench, "elements"), 1000);
        assert!(bench.contains("\"seconds\":"));
        assert!(bench.contains("\"elements_per_sec\":"));
    }
    let empty = success(&["map", "0", "17", "guided"]);
    assert_eq!(number(&empty, "checksum"), 0);
    assert_eq!(number(&empty, "min_items"), 0);
    assert_eq!(number(&empty, "max_items"), 0);
}

#[test]
fn default_schedule_and_empty_speedup_match_protocol() {
    let map = success(&["map", "7", "2"]);
    assert!(map.contains("\"schedule\":\"static\""));
    let skew = success(&["skew", "7", "2"]);
    assert!(skew.contains("\"schedule\":\"static\""));
    let bench = success(&["bench", "0", "2"]);
    assert_eq!(number(&bench, "elements"), 0);
    assert!(bench.contains("\"elements_per_sec\":0}") || bench.contains("\"elements_per_sec\":0,"));
    let speedup = success(&["speedup", "0", "2"]);
    assert!(speedup.contains("\"speedup\":0}") || speedup.contains("\"speedup\":0,"));
    assert!(boolean(&speedup, "checksums_match"));
}

#[test]
fn errors_have_empty_stdout_nonzero_status_and_stderr() {
    for args in [
        vec!["заведомо-неизвестная-команда"],
        vec![],
        vec!["map", "10", "0"],
        vec!["skew", "10", "0"],
        vec!["stress", "10", "0"],
        vec!["bench", "10", "0"],
        vec!["speedup", "10", "0"],
        vec!["map", "10", "2", "unknown"],
        vec!["map", "-1", "2"],
        vec!["map", "abc", "2"],
        vec!["reference", "10", "uniform"],
        vec!["stress", "10", "2", "dynamic"],
        vec!["info", "extra"],
        vec!["map", "18446744073709551615", "1"],
        vec!["map", "10", "18446744073709551615"],
    ] {
        failure(&args);
    }
}
