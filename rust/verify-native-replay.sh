#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
if [[ $# -ne 1 ]]; then
    echo "usage: $0 /absolute/path/to/native-guerite" >&2
    exit 2
fi
native_binary=$1
if [[ "$native_binary" != /* || ! -x "$native_binary" || -d "$native_binary" ]]; then
    echo "native binary must be an existing absolute executable file" >&2
    exit 2
fi
magic=$(od -An -tx1 -N4 "$native_binary" | tr -d ' \n')
[[ "$magic" == 7f454c46 ]] || {
    echo "positive native candidate must be an ELF executable" >&2
    exit 2
}

if [[ -n "${GUERITE_REPLAY_RECEIPTS:-}" ]]; then
    receipt_dir=$GUERITE_REPLAY_RECEIPTS
    [[ "$receipt_dir" == /* ]] || { echo "GUERITE_REPLAY_RECEIPTS must be absolute" >&2; exit 2; }
    mkdir -p "$receipt_dir"
    [[ -d "$receipt_dir" && -z "$(find "$receipt_dir" -mindepth 1 -maxdepth 1 -print -quit)" ]] || {
        echo "replay receipt directory must be empty and exclusive" >&2
        exit 2
    }
else
    receipt_dir=$(mktemp -d /tmp/guerite-native-replay.XXXXXX)
fi
readonly receipt_dir
printf 'RUNNING\n' > "$receipt_dir/verdict.txt"
fail_run() {
    printf 'FAIL\n' > "$receipt_dir/verdict.txt"
}
trap fail_run ERR

launcher="$ROOT/.venv/bin/python $ROOT/rust/fixtures/guerite_launcher.py"
normalization_hash=$(sha256sum "$ROOT/rust/app-cases/rust-anything.json" | awk '{print $1}')
[[ "$normalization_hash" == 9bd87995edc079b0306e033d615e115828dc5d9c83998ee1fe2c7de884f270f2 ]] || {
    echo "Rust Anything normalization config identity changed" >&2
    exit 1
}
EXPECTED_CASE_MANIFEST=$(cat <<'MANIFEST'
metrics-after-trigger.toml d05c964e98c3b9293ce572141c4333dd81a4a9c54a66400b3b461915a0bac9ea
metrics-authorized.toml d05c964e98c3b9293ce572141c4333dd81a4a9c54a66400b3b461915a0bac9ea
metrics-unauthorized.toml 8775529b0e40c90ad0efd847a3f98d533f9c7d878679dfe15db345dd7db44b54
trap-001-get-rust-anything-missin.toml 7b55c28476fca151f9638d554891d56008b92f10dd653e13d388863af5662ffd
trap-002-get-v1.toml 0ab7ae9bff512ff487b6cca0193addfc3f33154b49cf0dd2fa72816fc158e627
trap-003-get-v1.toml d7ab976e744ead976bc928f37075692c0de79ce3acfccf8ae793259480f3ef9e
trap-004-post-v1.toml ae0aa0e7626e2de6092d509c21ad424fdeffcca0418fe8001c31724db5ae2c81
trap-005-post-v1.toml 16708f4d491e54b604ace3a0fb9fe530194ee3d5df38de674f8ebb5eb6d1ada9
trap-006-get-v1.toml 1b8d2633242edf2f8a8ce3f363e9ea45e029e20f7ad24b4974e63501d66942dc
trap-007-get-v1.toml 627638ffca0486b0dd9b8d5d918fe6eb4ad83d7165f44a2be240a4bff0361927
trap-008-get-v1.toml 2d264640224e3989550e3d182fe7d19a57de937bc3058cfbf90cb00b5f79d3a2
trap-009-post-v1.toml a7305cd9f294177d5644695f54c3cc2d2dbfda6564cc3abbae3ac050e95cc695
trap-010-post-v1.toml a30d6927badc73f04145664e673f7d3d95ab03b6bf14b7b417f8b63d262e4763
trap-011-get-v1.toml feb79d67df0f18f3c24af1bb5b5b8d9faee7f2ebb25232575be0354a85723ff1
trap-012-get-v1.toml 5564b57d72b22b541f1fd4529325408b5e2e6970d287fdd582b520bbc40a3180
trap-013-get-v1.toml 13a7ec107e429b97f055d82b9c692d759eff1e937420ea0508c4338e5e896cbc
trap-014-post-v1.toml 434eac4da65579c92867099a71fe62e475c7776c1ad295c11e668f4d3ac01125
trap-015-post-v1.toml 14f18b8bbae47d9709480bf2c85c36cc00954fee96f8c6a897bb2fc083bb7c49
trap-016-get-v1.toml 1fec35489b755e6e1f8ae78f5ae65df73d6e91f6ff81ce1c1c943eba7994e082
trap-017-get-v1.toml 04de0a5628dd3be437f3de1833d0ab43adbfbf67b89bf1ebfcdd2d812de36587
trap-018-get-v1.toml 63a6d605cb78dd92c8feab64d98bfe4d746a8792de87a6be92de0e0bf7772e04
trap-019-post-v1.toml ccf86c68993e44461e2af891e54b09d1d940b521690b3d976b6b4407af08315e
trap-020-post-v1.toml eee78587c846a9b1098a737434af8f7446deaacd493d1a7ff04f06c0463d6139
trap-021-get-v1.toml 3e5783f0f6c2cf03354e9b7825993b7e5313765f6e217405e229c4783b2a5968
trap-022-get-v1.toml 98b65b727bd1c41ae1ddba166d7d4d3696cfa9d9dfa4680df04e886058197056
trap-023-get-v1.toml b2fcc208c5ba26d37c41f9e31db01a03478dca31d9b68638fb067d64ce8db9d7
trap-024-post-v1.toml ef0248095e4c555fca7cc86f02699d870db8227351a772b5ec2046702703f758
trap-025-post-v1.toml 1d6fc701a69b3488c81172222195df353e1557e8ca2b7dd8c40e7ff3eeaefdbd
trap-026-get-v1.toml 6c07e4c4fcc20f92fd8e3790dabc19e82044583b3b9b71e24e79f4a136cb1495
trap-027-get-v1.toml fa84f08f71881515b538ea317477d1dae7b6f35f748e2828746241dd0ddaa08f
trap-028-post-v1.toml bb6a4641077b69d75e78d627d4dc942e01bb5111b93a184490e950110bbe93a8
trap-029-post-v1.toml 382a8ad33787d6d92ad774c583afa1a4322ddfcc742ec3e5225afe9b089272dd
trap-030-get-v1.toml 84cdb68dd51feeb528492434bc5b560cc3b0d0224e420a95b2878b4a8f65dc2c
trap-031-post-v1.toml 75510f9dc0bfe40118b71672d7c2ea4f9c14e7373124f44d006b8ac3d9caa86d
trap-032-post-v1.toml 9ef824a04c7287108221bc83bbf9be5f577efdb77be89721d47440754098f9e9
trap-033-get-v1.toml d5932ecb8054880e18b5e1fe2706fafbe5babfb882f722b304f2a6f38db6886c
trap-034-post-v1.toml ab607504277d67d8ebc158937c5aae28efb4a9d1e62edc286f136cf4c33d2b27
trap-035-post-v1.toml 16cca83b18a59ee625f82c7f0c9df9b1ac2f69765e25a1562090a9e927ddd4a0
trap-036-get-v1.toml 0418f9493733e36e8f5f6693be6b97b09c9a6f86ffd8913e733ab91f223f0ec8
trap-037-post-v1.toml b40130c6b31fa60d6ec34bb918febe2b167cd1891b1515e76a66cc8b964d8607
trap-038-post-v1.toml d75ec9b6751decdc2b8080c1c5303e5441a17ad46a322f3029e9bd85c2b08c59
trap-039-get-v1.toml 322ae233e2a7266bf0561e887d2517ad131eb3e11e5b810d64f9fb781b2a760f
trap-040-post-v1.toml d498f7a98b554457b425f9a466abe55e7ba55a06368151dcf0ebfc038e52325c
trap-041-post-v1.toml df0e6a917bb12109171fe6415a16f69957671cdb5703c96cf9787bd4659c30f1
update-authorized.toml 44844746f38353b9263d8c2910f375e5bd19e9fd9e50243e6bdd676303826e18
update-unauthorized.toml 7b35e0f2a46e633211844e4278ea63f0edce730fac92bf45b16ee142b5f0679f
metrics-after-trigger.body 8c18688f32d5e26be2aa073b96764fe1b2c5d6f4a7125a1364f1cdd23616aa21
metrics-authorized.body 8c18688f32d5e26be2aa073b96764fe1b2c5d6f4a7125a1364f1cdd23616aa21
metrics-unauthorized.body e9d83f01c9aff03af6380e341aad90a5547d378ef54582383c6c9a35c53181af
trap-001-get-rust-anything-missin.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-002-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-003-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-004-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-005-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-006-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-007-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-008-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-009-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-010-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-011-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-012-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-013-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-014-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-015-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-016-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-017-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-018-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-019-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-020-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-021-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-022-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-023-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-024-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-025-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-026-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-027-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-028-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-029-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-030-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-031-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-032-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-033-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-034-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-035-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-036-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-037-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-038-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-039-get-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-040-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
trap-041-post-v1.body d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
update-authorized.body 6aef76c6cb359f6ffaf9c6e9881c902b73eeba4562f186e1cd9861bb18b5c021
update-unauthorized.body e9d83f01c9aff03af6380e341aad90a5547d378ef54582383c6c9a35c53181af
MANIFEST
)
ACTUAL_CASE_MANIFEST=$(for case in "$ROOT"/rust/app-cases/http/*.toml "$ROOT"/rust/app-cases/http/*.body; do [[ -e "$case" ]] || continue; printf '%s %s\n' "$(basename "$case")" "$(sha256sum "$case" | awk '{print $1}')"; done)
[[ "$ACTUAL_CASE_MANIFEST" == "$EXPECTED_CASE_MANIFEST" ]] || { echo 'HTTP TOML/body fixture manifest identity changed' >&2; exit 1; }

env -u GUERITE_NATIVE_BINARY rust-anything app replay "$ROOT" \
    --build "$launcher" > "$receipt_dir/oracle.txt"
env -u GUERITE_NATIVE_BINARY rust-anything app replay "$ROOT" \
    --build "$launcher" --json > "$receipt_dir/oracle.json"

candidate_wrapper="$receipt_dir/candidate-wrapper"
candidate_launches="$receipt_dir/candidate-launches.txt"
printf '#!/usr/bin/env bash\necho launch >> %q\nexec %q "$@"\n' \
    "$candidate_launches" "$native_binary" > "$candidate_wrapper"
chmod 0700 "$candidate_wrapper"
env GUERITE_NATIVE_BINARY="$candidate_wrapper" rust-anything app replay "$ROOT" \
    --build "$launcher" > "$receipt_dir/candidate.txt"
env GUERITE_NATIVE_BINARY="$candidate_wrapper" rust-anything app replay "$ROOT" \
    --build "$launcher" --json > "$receipt_dir/candidate.json"
positive_launches=$(wc -l < "$candidate_launches" | tr -d ' ')
[[ "$positive_launches" -ge 1 ]] || {
    echo "candidate was not directly witnessed launching" >&2
    exit 1
}
printf 'positive candidate launches: %s\n' "$positive_launches" > "$receipt_dir/verification.txt"

sha256sum "$native_binary" > "$receipt_dir/candidate.sha256"
git -C "$ROOT" rev-parse HEAD > "$receipt_dir/git-commit.txt"
if [[ -n "$(git -C "$ROOT" status --porcelain)" ]]; then
    echo yes > "$receipt_dir/git-dirty.txt"
else
    echo no > "$receipt_dir/git-dirty.txt"
fi

"$ROOT/.venv/bin/python" - "$receipt_dir/oracle.json" "$receipt_dir/candidate.json" \
    "$ROOT/rust/app-cases/http" <<'PY'
import hashlib
import json
import sys
from pathlib import Path

manifest = []
for path in sorted(Path(sys.argv[3]).glob("*.toml")) + sorted(Path(sys.argv[3]).glob("*.body")):
    manifest.append((path.name, hashlib.sha256(path.read_bytes()).hexdigest()))
config = Path(sys.argv[3]).parent / "rust-anything.json"
manifest.append((config.name, hashlib.sha256(config.read_bytes()).hexdigest()))
if len([name for name, _ in manifest if name.endswith(".toml")]) != 46:
    raise SystemExit(f"expected exactly 46 HTTP case manifests, got {len(manifest)}")
with open(Path(sys.argv[1]).parent / "case-manifest.json", "w", encoding="utf-8") as handle:
    json.dump(manifest, handle, sort_keys=True, indent=2)

for role, path in zip(("oracle", "candidate"), sys.argv[1:3], strict=True):
    with open(path, encoding="utf-8") as handle:
        report = json.load(handle)
    if report.get("failures"):
        raise SystemExit(f"{role} replay failures were reported")
    if report.get("passed") != report.get("total"):
        raise SystemExit(f"{role} replay did not pass every discovered case")
    if report.get("skipped") != 0:
        raise SystemExit(f"{role} replay skipped coverage")
    if report.get("total") != 46:
        raise SystemExit(f"{role} expected 46 cases, got {report.get('total')}")
    print(f"{role}: {report['passed']}/{report['total']} passed; 0 skipped")
PY

negative="$receipt_dir/negative-candidate"
launch_log="$receipt_dir/native-launches.txt"
printf '#!/usr/bin/env bash\necho launch >> %q\nexit 42\n' "$launch_log" > "$negative"
chmod 0700 "$negative"
if env GUERITE_NATIVE_BINARY="$negative" rust-anything app replay "$ROOT" \
    --build "$launcher" --case update-unauthorized --json \
    > "$receipt_dir/negative-candidate.json" 2>&1; then
    echo "negative candidate unexpectedly passed replay" >&2
    exit 1
fi
[[ -s "$launch_log" ]] || {
    echo "negative candidate did not launch" >&2
    exit 1
}
positive_launches=$(wc -l < "$launch_log" | tr -d ' ')
printf 'negative candidate launches: %s\n' "$positive_launches" >> "$receipt_dir/verification.txt"

printf 'PASS\n' > "$receipt_dir/verdict.txt"
printf 'candidate replay receipts: %s\n' "$receipt_dir"
trap - ERR
