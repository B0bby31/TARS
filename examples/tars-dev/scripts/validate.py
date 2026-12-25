#!/usr/bin/env python3
"""Offline validator for examples/tars-dev.

Runs `kustomize build` on the base and all four overlays, converts YAML via
`yq -o=json` (zero pip dependencies), and asserts every TARS runtime, CRD,
contract, security, and Dockerfile invariant.
"""

from __future__ import annotations

import json
import pathlib
import re
import subprocess
import sys
from typing import Any

EXAMPLE_DIR = pathlib.Path(__file__).resolve().parent.parent
REPO_ROOT = EXAMPLE_DIR.parent.parent
SKILLS_ROOT = EXAMPLE_DIR / "base" / "skills"
CONTAINERS_DIR = EXAMPLE_DIR / "containers"

EXPECTED_PROFILES = {
    "tars-lead",
    "tars-architect",
    "tars-go-engineer",
    "tars-k8s-ops",
    "tars-web-qa",
    "tars-spec-docs",
    "tars-security-reviewer",
}

EXPECTED_DOCKERFILES = {
    "hands-readonly.Dockerfile",
    "hands-go-dev.Dockerfile",
    "hands-k8s-ops.Dockerfile",
    "hands-web-qa.Dockerfile",
    "hands-spec-docs.Dockerfile",
}

OVERLAYS = [
    "kind-no-kata",
    "hibernation",
    "oci-skillpacks",
    "strict-egress",
]

ALLOWED_CAPABILITIES_KEYS = {
    "disableLocalTools",
    "disableWebTools",
    "disableSlashCommands",
    "allowedTools",
}

ALLOWED_SKILLS_KEYS = {"policyFrom", "skills"}
ALLOWED_POLICY_FROM_KEYS = {"skillPack", "sourcePath"}
ALLOWED_SKILL_ENTRY_KEYS = {"skillPack", "sourcePath", "name"}
ALLOWED_VIEW_KINDS = {"vnc", "terminal_pty"}
DNS1123_LABEL_RE = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")


class ValidationError(Exception):
    pass


def fail(errors: list[str], msg: str) -> None:
    errors.append(msg)


def run_json_cmd(cmd: list[str], input_bytes: bytes | None = None) -> Any:
    res = subprocess.run(cmd, input=input_bytes, capture_output=True, check=False)
    if res.returncode != 0:
        raise ValidationError(
            f"command failed ({res.returncode}): {' '.join(cmd)}\n"
            f"stderr: {res.stderr.decode(errors='replace').strip()}"
        )
    return json.loads(res.stdout.decode("utf-8"))


def kustomize_docs(path: pathlib.Path) -> list[dict[str, Any]]:
    kres = subprocess.run(
        ["kustomize", "build", str(path)],
        capture_output=True,
        check=False,
    )
    if kres.returncode != 0:
        raise ValidationError(
            f"kustomize build failed for {path}:\n"
            f"{kres.stderr.decode(errors='replace').strip()}"
        )
    yres = subprocess.run(
        ["yq", "eval-all", "-o=json", "[.]", "-"],
        input=kres.stdout,
        capture_output=True,
        check=False,
    )
    if yres.returncode != 0:
        raise ValidationError(
            f"yq failed parsing kustomize output for {path}:\n"
            f"{yres.stderr.decode(errors='replace').strip()}"
        )
    docs = json.loads(yres.stdout.decode("utf-8"))
    return [d for d in docs if isinstance(d, dict)]


def yq_load(path: pathlib.Path) -> Any:
    return run_json_cmd(["yq", "eval", "-o=json", ".", str(path)])


def by_key(items: list[dict[str, Any]] | None, name: str) -> dict[str, Any] | None:
    for item in items or []:
        if item.get("name") == name:
            return item
    return None


def env_map(container: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for entry in container.get("env") or []:
        if "value" in entry:
            out[entry["name"]] = str(entry["value"])
    return out


def mount_map(container: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {m["name"]: m for m in container.get("volumeMounts") or []}


def flatten_key(source_path: str) -> str:
    return source_path.strip("/").replace("/", "--")


def validate_source_path(errors: list[str], ctx: str, p: str) -> None:
    if not p:
        fail(errors, f"{ctx}: sourcePath must not be empty")
        return
    if "\\" in p or "\x00" in p or p.startswith("/") or p.endswith("/"):
        fail(errors, f"{ctx}: invalid sourcePath {p!r}")
        return
    for seg in p.split("/"):
        if seg in ("", ".", "..") or seg.strip() != seg:
            fail(errors, f"{ctx}: invalid segment {seg!r} in sourcePath {p!r}")


def check_frontmatter(errors: list[str], skill_md: pathlib.Path) -> None:
    text = skill_md.read_text(encoding="utf-8").replace("\r\n", "\n")
    if not text.startswith("---\n"):
        fail(errors, f"{skill_md}: SKILL.md must begin with '---' YAML frontmatter")
        return
    rest = text[len("---\n") :]
    end = rest.find("\n---\n")
    if end < 0:
        if rest.endswith("\n---"):
            end = len(rest) - len("\n---")
        else:
            fail(errors, f"{skill_md}: missing closing '---' frontmatter delimiter")
            return
    fm = run_json_cmd(["yq", "eval", "-o=json", ".", "-"], rest[:end].encode("utf-8"))
    if not isinstance(fm, dict):
        fail(errors, f"{skill_md}: frontmatter must be a YAML mapping")
        return
    for field in ("name", "description"):
        val = fm.get(field)
        if not isinstance(val, str) or not val.strip():
            fail(errors, f"{skill_md}: frontmatter '{field}' must be non-empty")


def index_docs(docs: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for doc in docs:
        kind = doc.get("kind", "")
        name = doc.get("metadata", {}).get("name", "")
        out[f"{kind}/{name}"] = doc
    return out


def validate_base(errors: list[str], docs: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    indexed = index_docs(docs)

    skills_cm = indexed.get("ConfigMap/tars-dev-skills")
    if not skills_cm:
        fail(errors, "base: missing generated ConfigMap/tars-dev-skills")
        skills_data: dict[str, str] = {}
    else:
        skills_data = skills_cm.get("data") or {}
        if skills_cm.get("metadata", {}).get("namespace") != "agent-sandboxes":
            fail(errors, "base: ConfigMap/tars-dev-skills must be in agent-sandboxes")

    skillpack = indexed.get("SkillPack/tars-dev")
    if not skillpack:
        fail(errors, "base: missing SkillPack/tars-dev")
    elif skillpack.get("spec", {}).get("source", {}).get("configMapRef", {}).get("name") != "tars-dev-skills":
        fail(errors, "base: SkillPack/tars-dev must reference configMapRef tars-dev-skills")

    # Validate profile ConfigMaps strictly against pkg/contract
    profile_cfgs: dict[str, dict[str, Any]] = {}
    for key, doc in indexed.items():
        if not key.startswith("ConfigMap/tars-agy-cfg-"):
            continue
        cm_name = doc["metadata"]["name"]
        if doc["metadata"].get("namespace") != "agent-sandboxes":
            fail(errors, f"{cm_name}: must be in namespace agent-sandboxes")
        data = doc.get("data") or {}
        profile_cfgs[cm_name] = data
        for fname in data:
            if fname not in ("capabilities.json", "POLICY.md", "skills.json"):
                fail(errors, f"{cm_name}: unexpected key {fname!r} (seed-home ignores it)")
        if "capabilities.json" not in data:
            fail(errors, f"{cm_name}: missing capabilities.json")
        else:
            caps = json.loads(data["capabilities.json"])
            extra = set(caps.keys()) - ALLOWED_CAPABILITIES_KEYS
            if extra:
                fail(errors, f"{cm_name}/capabilities.json: unknown keys {sorted(extra)}")
            for i, tool in enumerate(caps.get("allowedTools") or []):
                if not isinstance(tool, str) or not tool.strip():
                    fail(errors, f"{cm_name}/capabilities.json: allowedTools[{i}] must be non-empty string")
        if "skills.json" not in data:
            fail(errors, f"{cm_name}: missing skills.json")
        else:
            manifest = json.loads(data["skills.json"])
            extra = set(manifest.keys()) - ALLOWED_SKILLS_KEYS
            if extra:
                fail(errors, f"{cm_name}/skills.json: unknown keys {sorted(extra)}")
            pf = manifest.get("policyFrom")
            if pf is not None:
                extra_pf = set(pf.keys()) - ALLOWED_POLICY_FROM_KEYS
                if extra_pf:
                    fail(errors, f"{cm_name}/skills.json policyFrom: unknown keys {sorted(extra_pf)}")
                sp = pf.get("skillPack", "")
                src = pf.get("sourcePath", "")
                if not DNS1123_LABEL_RE.match(sp):
                    fail(errors, f"{cm_name}/skills.json policyFrom: invalid skillPack {sp!r}")
                validate_source_path(errors, f"{cm_name}/policyFrom", src)
                disk_path = SKILLS_ROOT / src
                if not disk_path.is_file() or disk_path.stat().st_size == 0:
                    fail(errors, f"{cm_name}/skills.json policyFrom: file missing/empty on disk: {disk_path}")
                cm_key = flatten_key(src)
                if not skills_data.get(cm_key, "").strip():
                    fail(errors, f"{cm_name}/skills.json policyFrom: key {cm_key!r} missing/empty in ConfigMap/tars-dev-skills")
            seen_rules: set[str] = set()
            seen_skills: set[str] = set()
            for idx, entry in enumerate(manifest.get("skills") or []):
                extra_e = set(entry.keys()) - ALLOWED_SKILL_ENTRY_KEYS
                if extra_e:
                    fail(errors, f"{cm_name}/skills.json skills[{idx}]: unknown keys {sorted(extra_e)}")
                sp = entry.get("skillPack", "")
                src = entry.get("sourcePath", "")
                if not DNS1123_LABEL_RE.match(sp):
                    fail(errors, f"{cm_name}/skills.json skills[{idx}]: invalid skillPack {sp!r}")
                validate_source_path(errors, f"{cm_name}/skills[{idx}]", src)
                is_rule = src.startswith("rules/")
                target = entry.get("name") or (
                    pathlib.PurePosixPath(src).parent.name
                    if not is_rule and pathlib.PurePosixPath(src).name == "SKILL.md"
                    else pathlib.PurePosixPath(src).name
                )
                if is_rule:
                    if target in seen_rules:
                        fail(errors, f"{cm_name}/skills.json: duplicate rule target {target!r}")
                    seen_rules.add(target)
                    disk_path = SKILLS_ROOT / src
                    if not disk_path.is_file() or disk_path.stat().st_size == 0:
                        fail(errors, f"{cm_name}/skills.json rule missing/empty: {disk_path}")
                    cm_key = flatten_key(src)
                else:
                    if src.lower().endswith(".md") and pathlib.PurePosixPath(src).name != "SKILL.md":
                        fail(errors, f"{cm_name}/skills.json skills[{idx}]: skill .md must be SKILL.md")
                    if target in seen_skills:
                        fail(errors, f"{cm_name}/skills.json: duplicate skill target {target!r}")
                    seen_skills.add(target)
                    disk_path = SKILLS_ROOT / src
                    if disk_path.is_dir():
                        skill_md = disk_path / "SKILL.md"
                    else:
                        skill_md = disk_path
                    if not skill_md.is_file() or skill_md.stat().st_size == 0:
                        fail(errors, f"{cm_name}/skills.json skill missing/empty: {skill_md}")
                    flat = flatten_key(src)
                    cm_key = flat if pathlib.PurePosixPath(src).name == "SKILL.md" else f"{flat}--SKILL.md"
                if not skills_data.get(cm_key, "").strip():
                    fail(errors, f"{cm_name}/skills.json skills[{idx}]: key {cm_key!r} missing/empty in ConfigMap/tars-dev-skills")

    # Templates and pools
    templates = {
        doc["metadata"]["name"]: doc
        for doc in docs
        if doc.get("kind") == "SandboxTemplate"
    }
    pools = {
        doc["metadata"]["name"]: doc
        for doc in docs
        if doc.get("kind") == "SandboxWarmPool"
    }
    profiles = {
        doc["metadata"]["name"]: doc
        for doc in docs
        if doc.get("kind") == "AgentProfile"
    }

    if set(profiles.keys()) != EXPECTED_PROFILES:
        fail(errors, f"base: profiles mismatch: got {sorted(profiles.keys())}, want {sorted(EXPECTED_PROFILES)}")

    for tname, tpl in templates.items():
        validate_template(errors, tname, tpl, profile_cfgs, expect_kata=True, expect_oci=False)

    for pname, pool in pools.items():
        tref = pool.get("spec", {}).get("sandboxTemplateRef", {}).get("name", "")
        if tref not in templates:
            fail(errors, f"SandboxWarmPool/{pname}: references missing template {tref!r}")

    # Profile -> pool -> template alignment
    spawning: dict[str, list[str]] = {}
    workers: set[str] = set()
    for name, prof in profiles.items():
        if prof.get("metadata", {}).get("namespace") != "agent-orchestrator":
            fail(errors, f"AgentProfile/{name}: must be in namespace agent-orchestrator")
        spec = prof.get("spec") or {}
        brain_spec = spec.get("brain") or {}
        if brain_spec.get("harness") != "agy":
            fail(errors, f"AgentProfile/{name}: brain.harness must be 'agy'")
        pool_name = (spec.get("sandbox") or {}).get("warmPool", "")
        if pool_name not in pools:
            fail(errors, f"AgentProfile/{name}: warmPool {pool_name!r} not found")
            continue
        tpl_name = pools[pool_name]["spec"]["sandboxTemplateRef"]["name"]
        tpl = templates[tpl_name]
        pod_spec = tpl["spec"]["podTemplate"]["spec"]
        pod_labels = tpl["spec"]["podTemplate"]["metadata"].get("labels") or {}
        seed = by_key(pod_spec.get("initContainers"), "seed-home")
        brain_c = by_key(pod_spec.get("containers"), "brain")
        hands_c = by_key(pod_spec.get("containers"), "hands")

        if seed and brain_c:
            if seed["image"] != brain_c["image"] or brain_c["image"] != brain_spec.get("image"):
                fail(errors, f"AgentProfile/{name}: brain image mismatch across profile/seed-home/brain")

        orch = spec.get("orchestration") or {}
        allow_spawn = bool(orch.get("allowSpawn"))
        is_control = pod_labels.get("tars.io/control-plane") == "true"
        hands_none = (spec.get("hands") or {}).get("provider") == "none"
        if not (allow_spawn == is_control == (hands_c is None) == hands_none):
            fail(
                errors,
                f"AgentProfile/{name}: spawn/control-plane/no-hands invariant violated "
                f"(allowSpawn={allow_spawn}, control={is_control}, hands_c={hands_c is not None}, provider_none={hands_none})",
            )
        if allow_spawn:
            children = orch.get("allowedChildProfiles") or []
            if not children:
                fail(errors, f"AgentProfile/{name}: allowSpawn=true but allowedChildProfiles is empty")
            spawning[name] = children
        else:
            workers.add(name)

        if hands_c is not None:
            henv = env_map(hands_c)
            want_ro = "true" if (spec.get("hands") or {}).get("readOnly") else "false"
            if henv.get("HANDS_READ_ONLY") != want_ro:
                fail(errors, f"AgentProfile/{name}: hands.readOnly={want_ro} vs template HANDS_READ_ONLY={henv.get('HANDS_READ_ONLY')}")
            views = (spec.get("sandbox") or {}).get("liveViews") or []
            for v in views:
                if v not in ALLOWED_VIEW_KINDS:
                    fail(errors, f"AgentProfile/{name}: unknown liveView kind {v!r}")
            if "terminal_pty" in views and henv.get("HANDS_VIEW_PORT") != "8001":
                fail(errors, f"AgentProfile/{name}: terminal_pty declared without HANDS_VIEW_PORT=8001")
            if "vnc" in views and henv.get("HANDS_DESKTOP") != "true":
                fail(errors, f"AgentProfile/{name}: vnc declared without HANDS_DESKTOP=true")
            if not views and henv.get("HANDS_VIEW_PORT"):
                fail(errors, f"AgentProfile/{name}: template sets HANDS_VIEW_PORT but profile declares no liveViews")
        else:
            if (spec.get("sandbox") or {}).get("liveViews"):
                fail(errors, f"AgentProfile/{name}: profile without hands must not declare liveViews")

        limits = spec.get("limits") or {}
        if not limits.get("maxIdleTtlSeconds"):
            fail(errors, f"AgentProfile/{name}: limits.maxIdleTtlSeconds must be set")
        if limits.get("defaultRunTimeoutSeconds", 0) > limits.get("maxRunTimeoutSeconds", 10**9):
            fail(errors, f"AgentProfile/{name}: defaultRunTimeoutSeconds > maxRunTimeoutSeconds")
        if limits.get("defaultIdleTtlSeconds", 0) > limits.get("maxIdleTtlSeconds", 10**9):
            fail(errors, f"AgentProfile/{name}: defaultIdleTtlSeconds > maxIdleTtlSeconds")

        # Validate outputSchema is paired with mcp(tars-result/*) in profile-cfg
        pcfg_vol = by_key(pod_spec.get("volumes"), "profile-cfg")
        if pcfg_vol:
            cm_name = pcfg_vol["configMap"]["name"]
            caps = json.loads(profile_cfgs[cm_name]["capabilities.json"])
            has_result_tool = "mcp(tars-result/*)" in (caps.get("allowedTools") or [])
            if spec.get("outputSchema") and not has_result_tool:
                fail(errors, f"AgentProfile/{name}: has outputSchema but {cm_name} lacks mcp(tars-result/*)")

    for parent, children in spawning.items():
        for child in children:
            if child not in workers:
                fail(errors, f"AgentProfile/{parent}: allowedChildProfile {child!r} is not a non-spawning worker profile")

    return indexed


def validate_template(
    errors: list[str],
    tname: str,
    tpl: dict[str, Any],
    profile_cfgs: dict[str, dict[str, Any]],
    expect_kata: bool,
    expect_oci: bool,
) -> None:
    meta = tpl.get("metadata") or {}
    if meta.get("namespace") != "agent-sandboxes":
        fail(errors, f"SandboxTemplate/{tname}: must be in namespace agent-sandboxes")
    pod_meta = tpl.get("spec", {}).get("podTemplate", {}).get("metadata") or {}
    pod_labels = pod_meta.get("labels") or {}
    if pod_labels.get("tars.io/role") != "session-sandbox":
        fail(errors, f"SandboxTemplate/{tname}: missing label tars.io/role=session-sandbox")
    if not pod_labels.get("tars.io/profile-role"):
        fail(errors, f"SandboxTemplate/{tname}: missing label tars.io/profile-role")

    pod_spec = tpl["spec"]["podTemplate"]["spec"]
    if expect_kata:
        if pod_spec.get("runtimeClassName") != "kata":
            fail(errors, f"SandboxTemplate/{tname}: must set runtimeClassName: kata")
        if not pod_spec.get("nodeSelector"):
            fail(errors, f"SandboxTemplate/{tname}: must set nodeSelector")
        if not pod_spec.get("tolerations"):
            fail(errors, f"SandboxTemplate/{tname}: must set tolerations")
    else:
        for field in ("runtimeClassName", "nodeSelector", "tolerations"):
            if field in pod_spec:
                fail(errors, f"kind-no-kata SandboxTemplate/{tname}: {field} should be removed")

    if pod_spec.get("automountServiceAccountToken") is not False:
        fail(errors, f"SandboxTemplate/{tname}: automountServiceAccountToken must be false")
    if pod_spec.get("enableServiceLinks") is not False:
        fail(errors, f"SandboxTemplate/{tname}: enableServiceLinks must be false")
    psc = pod_spec.get("securityContext") or {}
    if psc.get("runAsNonRoot") is not True or (psc.get("seccompProfile") or {}).get("type") != "RuntimeDefault":
        fail(errors, f"SandboxTemplate/{tname}: pod securityContext must be restricted (runAsNonRoot + RuntimeDefault)")

    seed = by_key(pod_spec.get("initContainers"), "seed-home")
    brain = by_key(pod_spec.get("containers"), "brain")
    hands = by_key(pod_spec.get("containers"), "hands")
    if not seed or not brain:
        fail(errors, f"SandboxTemplate/{tname}: must have seed-home initContainer and brain container")
        return

    if seed.get("args") != ["seed-home"]:
        fail(errors, f"SandboxTemplate/{tname}: seed-home args must be ['seed-home']")

    # Hardening on every container
    for c in [seed, brain] + ([hands] if hands else []):
        sc = c.get("securityContext") or {}
        caps = (sc.get("capabilities") or {}).get("drop") or []
        if sc.get("allowPrivilegeEscalation") is not False or sc.get("readOnlyRootFilesystem") is not True or "ALL" not in caps:
            fail(errors, f"SandboxTemplate/{tname}/{c['name']}: not hardened (allowPrivilegeEscalation/readOnlyRootFilesystem/drop ALL)")
        want_uid = 1000 if c["name"] == "hands" else 65532
        if sc.get("runAsUser") != want_uid or sc.get("runAsGroup") != want_uid:
            fail(errors, f"SandboxTemplate/{tname}/{c['name']}: expected uid:gid {want_uid}:{want_uid}")

    # Brain must never use envFrom (agy uses oauth-seed via seed-home)
    if brain.get("envFrom"):
        fail(errors, f"SandboxTemplate/{tname}: agy brain must not set envFrom")

    # Volume isolation
    vols = {v["name"]: v for v in pod_spec.get("volumes") or []}
    sm, bm = mount_map(seed), mount_map(brain)
    if sm.get("oauth-seed", {}).get("mountPath") != "/oauth-seed" or not sm.get("oauth-seed", {}).get("readOnly"):
        fail(errors, f"SandboxTemplate/{tname}: seed-home must mount oauth-seed readOnly at /oauth-seed")
    if "oauth-seed" in bm:
        fail(errors, f"SandboxTemplate/{tname}: brain must not mount oauth-seed")
    if sm.get("profile-cfg", {}).get("mountPath") != "/profile-cfg":
        fail(errors, f"SandboxTemplate/{tname}: seed-home must mount profile-cfg at /profile-cfg")
    else:
        cm_ref = (vols.get("profile-cfg") or {}).get("configMap", {}).get("name")
        if cm_ref not in profile_cfgs:
            fail(errors, f"SandboxTemplate/{tname}: profile-cfg references missing ConfigMap {cm_ref!r}")
    if sm.get("skill-pack-tars-dev", {}).get("mountPath") != "/skill-packs/tars-dev":
        fail(errors, f"SandboxTemplate/{tname}: seed-home must mount skill-pack-tars-dev at /skill-packs/tars-dev")
    sp_vol = vols.get("skill-pack-tars-dev") or {}
    if expect_oci:
        if "image" not in sp_vol or "configMap" in sp_vol:
            fail(errors, f"oci-skillpacks SandboxTemplate/{tname}: skill-pack-tars-dev must be an image volume")
    else:
        if sp_vol.get("configMap", {}).get("name") != "tars-dev-skills":
            fail(errors, f"SandboxTemplate/{tname}: skill-pack-tars-dev must reference ConfigMap tars-dev-skills")

    # Attach token audience & isolation
    def token_audience(vname: str) -> str | None:
        sources = ((vols.get(vname) or {}).get("projected") or {}).get("sources") or []
        if len(sources) != 1:
            return None
        return (sources[0].get("serviceAccountToken") or {}).get("audience")

    if token_audience("attach-token") != "tars-attach":
        fail(errors, f"SandboxTemplate/{tname}: attach-token audience must be tars-attach")
    if "attach-token" not in bm:
        fail(errors, f"SandboxTemplate/{tname}: brain must mount attach-token")
    benv = env_map(brain)
    if not benv.get("TARS_ATTACH_URL", "").endswith(":8081/internal/acp/attach"):
        fail(errors, f"SandboxTemplate/{tname}: invalid TARS_ATTACH_URL {benv.get('TARS_ATTACH_URL')!r}")
    if not benv.get("TARS_ATTACH_TOKEN_FILE", "").startswith(bm.get("attach-token", {}).get("mountPath", "\x00")):
        fail(errors, f"SandboxTemplate/{tname}: TARS_ATTACH_TOKEN_FILE does not match attach-token mountPath")
    if bm.get("workspace", {}).get("mountPath") != "/workspace" or bm.get("workspace", {}).get("readOnly") is not True:
        fail(errors, f"SandboxTemplate/{tname}: brain must mount /workspace readOnly")

    if hands is None:
        if "workspace-token" in vols:
            fail(errors, f"SandboxTemplate/{tname}: lead template must not define workspace-token")
        if benv.get("TARS_HANDS_PREPARE_URL"):
            fail(errors, f"SandboxTemplate/{tname}: lead template must not set TARS_HANDS_PREPARE_URL")
        if pod_labels.get("tars.io/control-plane") != "true":
            fail(errors, f"SandboxTemplate/{tname}: lead template must set tars.io/control-plane=true")
        return

    if pod_labels.get("tars.io/control-plane") == "true":
        fail(errors, f"SandboxTemplate/{tname}: sandbox with hands must NOT set tars.io/control-plane=true")
    hm = mount_map(hands)
    henv = env_map(hands)
    if token_audience("workspace-token") != "tars-workspace-token":
        fail(errors, f"SandboxTemplate/{tname}: workspace-token audience must be tars-workspace-token")
    if "workspace-token" in bm or "attach-token" in hm or "oauth-seed" in hm or "brain-home" in hm or "profile-cfg" in hm or "brain-state" in hm:
        fail(errors, f"SandboxTemplate/{tname}: cross-container secret/volume leak detected")
    if "workspace-token" not in hm:
        fail(errors, f"SandboxTemplate/{tname}: hands must mount workspace-token")
    if hm.get("workspace", {}).get("mountPath") != "/workspace" or hm.get("workspace", {}).get("readOnly") is True:
        fail(errors, f"SandboxTemplate/{tname}: hands must mount /workspace read-write")
    if benv.get("TARS_HANDS_PREPARE_URL") != "http://localhost:8000/prepare":
        fail(errors, f"SandboxTemplate/{tname}: brain TARS_HANDS_PREPARE_URL mismatch")
    if henv.get("HANDS_PREPARE") != "true" or henv.get("REPO_DIR") != "/workspace":
        fail(errors, f"SandboxTemplate/{tname}: hands must set HANDS_PREPARE=true and REPO_DIR=/workspace")
    if not henv.get("TARS_WORKSPACE_TOKEN_URL", "").endswith(":8081/internal/workspace-token"):
        fail(errors, f"SandboxTemplate/{tname}: hands TARS_WORKSPACE_TOKEN_URL mismatch")
    if not henv.get("TARS_ARTIFACT_URL", "").endswith(":8081/internal/artifacts"):
        fail(errors, f"SandboxTemplate/{tname}: hands TARS_ARTIFACT_URL mismatch")


def validate_overlays(errors: list[str], base_profile_cfgs: dict[str, dict[str, Any]]) -> None:
    for overlay in OVERLAYS:
        ov_dir = EXAMPLE_DIR / "overlays" / overlay
        docs = kustomize_docs(ov_dir)
        indexed = index_docs(docs)
        templates = {
            doc["metadata"]["name"]: doc
            for doc in docs
            if doc.get("kind") == "SandboxTemplate"
        }

        if overlay == "kind-no-kata":
            for tname, tpl in templates.items():
                validate_template(errors, tname, tpl, base_profile_cfgs, expect_kata=False, expect_oci=False)

        elif overlay == "hibernation":
            prof = indexed.get("AgentProfile/tars-go-engineer")
            if not prof or not (prof.get("spec", {}).get("sandbox") or {}).get("hibernate"):
                fail(errors, "hibernation: AgentProfile/tars-go-engineer must set sandbox.hibernate=true")
            tpl = templates.get("tars-dev-go")
            if not tpl:
                fail(errors, "hibernation: missing SandboxTemplate/tars-dev-go")
            else:
                vcts = {c["metadata"]["name"] for c in tpl["spec"].get("volumeClaimTemplates") or []}
                if vcts != {"workspace", "brain-state"}:
                    fail(errors, f"hibernation: tars-dev-go volumeClaimTemplates={sorted(vcts)}, want ['brain-state', 'workspace']")
                pod_spec = tpl["spec"]["podTemplate"]["spec"]
                vol_names = {v["name"] for v in pod_spec.get("volumes") or []}
                if vcts & vol_names:
                    fail(errors, f"hibernation: PVC(s) also declared as pod volumes: {sorted(vcts & vol_names)}")
                brain = by_key(pod_spec["containers"], "brain")
                hands = by_key(pod_spec["containers"], "hands")
                bm = mount_map(brain)
                hm = mount_map(hands)
                if bm.get("brain-state", {}).get("mountPath") != "/home/brain/.gemini/antigravity-cli/conversations":
                    fail(errors, "hibernation: brain-state must mount at /home/brain/.gemini/antigravity-cli/conversations")
                if "brain-state" in hm:
                    fail(errors, "hibernation: hands must NEVER mount brain-state")
                validate_template(errors, "tars-dev-go", tpl, base_profile_cfgs, expect_kata=True, expect_oci=False)

        elif overlay == "oci-skillpacks":
            for tname, tpl in templates.items():
                validate_template(errors, tname, tpl, base_profile_cfgs, expect_kata=True, expect_oci=True)
            sp = indexed.get("SkillPack/tars-dev")
            if not sp or not (sp.get("spec", {}).get("source") or {}).get("oci", {}).get("reference"):
                fail(errors, "oci-skillpacks: SkillPack/tars-dev must use spec.source.oci")

        elif overlay == "strict-egress":
            policies = [d for d in docs if d.get("kind") == "CiliumNetworkPolicy"]
            if len(policies) < 6:
                fail(errors, f"strict-egress: expected >=6 CiliumNetworkPolicy docs, got {len(policies)}")
            for pol in policies:
                if pol.get("metadata", {}).get("namespace") != "agent-sandboxes":
                    fail(errors, f"strict-egress: {pol['metadata']['name']} must be in agent-sandboxes")
                sel = (pol.get("spec", {}).get("endpointSelector") or {}).get("matchLabels") or {}
                if not sel.get("tars.io/profile-role"):
                    fail(errors, f"strict-egress: {pol['metadata']['name']} must select tars.io/profile-role")


def validate_packs_and_skills(errors: list[str]) -> None:
    packs_path = SKILLS_ROOT / "packs.yaml"
    manifest = yq_load(packs_path)
    if manifest.get("version") != 1:
        fail(errors, f"packs.yaml: version must be 1, got {manifest.get('version')!r}")
    packs = manifest.get("packs") or []
    if not packs:
        fail(errors, "packs.yaml: packs must not be empty")
    for p in packs:
        if not DNS1123_LABEL_RE.match(p.get("name", "")):
            fail(errors, f"packs.yaml: invalid pack name {p.get('name')!r}")
        if not p.get("image"):
            fail(errors, f"packs.yaml: pack {p.get('name')!r} missing image")
        for s in p.get("sources") or []:
            local = s.get("local")
            if not local:
                continue
            local_root = REPO_ROOT / local
            for rel in s.get("paths") or []:
                validate_source_path(errors, f"packs.yaml/{p['name']}", rel)
                full = local_root / rel
                if not full.exists():
                    fail(errors, f"packs.yaml: missing path {full}")
                    continue
                if rel.startswith("skills/"):
                    skill_md = full / "SKILL.md" if full.is_dir() else full
                    if not skill_md.is_file():
                        fail(errors, f"packs.yaml: skill {rel} missing SKILL.md")
                    else:
                        check_frontmatter(errors, skill_md)


def validate_dockerfiles(errors: list[str]) -> None:
    found = {p.name for p in CONTAINERS_DIR.glob("*.Dockerfile")}
    if found != EXPECTED_DOCKERFILES:
        fail(errors, f"containers: expected {sorted(EXPECTED_DOCKERFILES)}, got {sorted(found)}")
    for fname in sorted(found):
        text = (CONTAINERS_DIR / fname).read_text(encoding="utf-8")
        for required in (
            "ARG HANDS_IMAGE=",
            "USER 1000:1000",
            "WORKDIR /workspace",
            'ENTRYPOINT ["/usr/local/bin/tars-hands"]',
        ):
            if required not in text:
                fail(errors, f"containers/{fname}: missing required directive {required!r}")
        if fname == "hands-readonly.Dockerfile" and 'HANDS_READ_ONLY="true"' not in text:
            fail(errors, f"containers/{fname}: should default HANDS_READ_ONLY=\"true\"")


def main() -> int:
    errors: list[str] = []
    try:
        print("Validating base kustomization...")
        base_docs = kustomize_docs(EXAMPLE_DIR / "base")
        validate_base(errors, base_docs)
        profile_cfgs = {
            doc["metadata"]["name"]: doc.get("data") or {}
            for doc in base_docs
            if doc.get("kind") == "ConfigMap" and doc["metadata"]["name"].startswith("tars-agy-cfg-")
        }

        print("Validating overlays:", ", ".join(OVERLAYS))
        validate_overlays(errors, profile_cfgs)

        print("Validating packs.yaml and SKILL.md frontmatter...")
        validate_packs_and_skills(errors)

        print("Validating Hands Dockerfiles...")
        validate_dockerfiles(errors)
    except ValidationError as exc:
        errors.append(str(exc))

    if errors:
        print(f"\nFAIL ({len(errors)} error(s)):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print("\nOK: base, 4 overlays, 7 profiles/pools/configs, packs.yaml, 10 SKILL.md files, and 5 Dockerfiles validated.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
