"""Continued pretraining of native SAGA sidecars on Apple Silicon.

MLX is used for training. The exported files are read by the Go plugin.
"""

import argparse
import hashlib
import json
from pathlib import Path
import tempfile

import mlx.core as mx
import mlx.nn as nn
import mlx.optimizers as optim
from mlx.utils import tree_flatten
import numpy as np


WIDTH, LAYERS, VOCAB = 2560, 32, 32000
LATENT, HEADS, INDEX, WINDOW, STRIDE, TOP = 64, 4, 8, 32, 4, 16
ELR_HIDDEN, ELR_RANK, MAX_LOOPS = 32, 16, 4
EXPERT_WIDTH, EXPERT_COUNT = 128, 4
PAIRS = ((6, 7), (22, 23), (30, 31))
BACKBONE = "08df88e77eb36e49be5f02595bf797e5d1a08ee747c5170087e21eac4515b46a"


def rms(x, weight=None, eps=1e-6):
    return mx.fast.rms_norm(x, weight, eps)


def straight_through(source, quantized):
    return source + mx.stop_gradient(quantized - source)


def quant_activation(x):
    peak = mx.max(mx.abs(x), axis=-1, keepdims=True)
    scale = mx.where(peak > 0, peak / 127, 1)
    dequantized = mx.round(x / scale) * scale
    return straight_through(x, dequantized)


def unpack_t64(data, rows, cols):
    blocks = np.frombuffer(data, dtype=np.uint8).reshape(rows, cols // 64, 18)
    scale = np.frombuffer(blocks[0, 0, :2].tobytes(), dtype="<f2")[0]
    if not np.isfinite(scale) or scale <= 0 or not np.all(blocks[..., :2] == blocks[0, 0, :2]):
        raise ValueError("invalid fixed T64 scale")
    codes = (blocks[..., None, 2:] >> np.arange(0, 8, 2, dtype=np.uint8)[:, None]) & 3
    if np.any(codes == 3):
        raise ValueError("reserved T64 weight code")
    return codes.reshape(rows, cols), np.float32(scale)


def pack_t64(codes, scale):
    rows, cols = codes.shape
    planes = codes.reshape(rows, cols // 64, 4, 16)
    packed = np.zeros(planes.shape[:2] + (18,), dtype=np.uint8)
    packed[..., :2] = np.frombuffer(np.float16(scale).tobytes(), dtype=np.uint8)
    packed[..., 2:] = np.bitwise_or.reduce(planes << np.arange(0, 8, 2, dtype=np.uint8)[:, None], axis=-2)
    return packed.tobytes()


def mlx_t64(data, rows, cols):
    codes, scale = unpack_t64(data, rows, cols)
    words = np.bitwise_or.reduce(codes.reshape(rows, cols // 16, 16).astype(np.uint32)
                                 << np.arange(0, 32, 2, dtype=np.uint32), axis=-1)
    scales = mx.full((rows, cols // 64), scale, dtype=mx.float32)
    return mx.array(words), scales, -scales


class Backbone:
    def __init__(self, directory):
        root = directory / "mmfree"
        paths = [root / name for name in ("paper.json", "paper.t64", "paper.npz", "tokenizer.json")]
        digest = hashlib.sha256()
        for path in paths:
            with path.open("rb") as source:
                digest.update(hashlib.file_digest(source, "sha256").digest())
        if digest.hexdigest() != BACKBONE:
            raise ValueError("SAGA backbone checksum mismatch")
        mapped = np.memmap(paths[1], mode="r", dtype=np.uint8)
        self.matrices = {}
        for key, spec in json.loads(paths[0].read_text()).items():
            offset, rows, cols = map(int, spec[:3])
            data = mapped[offset:offset + rows * cols // 64 * 18]
            name = key.removesuffix(".weight")
            self.matrices[name] = mlx_t64(data, rows, cols)
            mx.eval(self.matrices[name])
        with np.load(paths[2]) as aux:
            self.emb = mx.array((aux["model.embeddings.weight"].astype(np.uint32) << 16).view(np.float32))
            self.norms = {key.removesuffix(".weight"): mx.array(aux[key].reshape(-1))
                          for key in aux.files if key != "model.embeddings.weight"}
        probs = mx.softmax(self.norms["model.lower_bounds"].reshape(-1, WIDTH), axis=0)
        self.bounds = mx.cumsum(probs, axis=0) - probs[:1]
        mx.eval(self.emb, self.norms, self.bounds)

    def project(self, name, x):
        x = quant_activation(rms(x, self.norms[name + ".norm"], 1e-8))
        return mx.quantized_matmul(x, *self.matrices[name], group_size=64, bits=2)

    def attention(self, layer, prefix, x):
        f = self.bounds[layer] + (1 - self.bounds[layer]) * mx.sigmoid(self.project(prefix + "f_proj", x))
        u = self.project(prefix + "i_proj", x)
        g = rms(self.project(prefix + "g_proj", x), self.norms[prefix + "g_norm"])
        h = (1 - f) * nn.silu(u)
        # Associative scan of the affine HGRN state transitions. The sequence
        # starts at zero, independently for each row of the training batch.
        for offset in (1 << i for i in range((x.shape[1] - 1).bit_length())):
            h = mx.concatenate([h[:, :offset], h[:, offset:] + f[:, offset:] * h[:, :-offset]], axis=1)
            f = mx.concatenate([f[:, :offset], f[:, offset:] * f[:, :-offset]], axis=1)
        return self.project(prefix + "o_proj", g * nn.silu(h))


def hybrid_layout():
    for group, pair in enumerate(PAIRS):
        for member, layer in enumerate(pair):
            yield f"l{layer}.lat", LATENT, WIDTH
            yield f"l{layer}.q", HEADS * LATENT + (INDEX if member == 0 else 0), WIDTH
            yield f"l{layer}.out", WIDTH, HEADS * LATENT
        yield f"g{group}.router", EXPERT_COUNT, WIDTH
        for expert in range(EXPERT_COUNT):
            yield f"g{group}.e{expert}.gate", EXPERT_WIDTH * 2, WIDTH
            yield f"g{group}.e{expert}.down", WIDTH, EXPERT_WIDTH


def load_sidecars(root):
    elr = (root / "elr.bin").read_bytes()
    hybrid = (root / "hybrid.bin").read_bytes()
    if elr[:8] != b"SAGAELR\x01" or hybrid[:8] != b"SAGAMIX\x01":
        raise ValueError("unexpected SAGA sidecar version")
    params = {"elr": mx.array(np.frombuffer(elr[8:], dtype="<f4"))}
    offset = 8
    for key, rows, cols in hybrid_layout():
        if key.endswith(".router"):
            size = 4 * rows * cols
            params[key] = mx.array(np.frombuffer(hybrid[offset:offset + size], dtype="<f4").reshape(rows, cols))
        else:
            size = rows * cols // 64 * 18
            code, scale = unpack_t64(hybrid[offset:offset + size], rows, cols)
            params[key] = mx.array((code.astype(np.float32) - 1) * scale)
            params[key + ".log_scale"] = mx.array(np.log(scale))
        offset += size
    if offset != len(hybrid):
        raise ValueError("unexpected SAGA hybrid size")
    if not all(bool(mx.all(mx.isfinite(p)).item()) for p in params.values()):
        raise ValueError("nonfinite training parameters")
    return params


def weight_scale(log_scale):
    scale = mx.clip(mx.exp(log_scale), 2 ** -14, 65504)
    return straight_through(scale, scale.astype(mx.float16).astype(mx.float32))


def hybrid_matrices(params):
    result = {}
    for key, _, _ in hybrid_layout():
        w = params[key]
        if key.endswith(".router"):
            result[key] = w
        else:
            scale = weight_scale(params[key + ".log_scale"])
            # Straight-through rounding lets cross-entropy update both master
            # weights and the one FP16 scale stored by the native T64 layout.
            q = mx.clip(straight_through(w / scale, mx.round(w / scale)), -1, 1)
            result[key] = q * scale
    return result


def fp4(x):
    blocks = x.reshape(*x.shape[:-1], LATENT // 16, 16)
    peak = mx.max(mx.abs(blocks), axis=-1, keepdims=True)
    scale = mx.where(peak > 0, peak / 6, 1)
    value = blocks / scale
    cut = mx.array([.25, .75, 1.25, 1.75, 2.5, 3.5, 5.])
    code = mx.stop_gradient(mx.sum(mx.abs(value)[..., None] > cut, axis=-1))
    levels = mx.array([0, .5, 1, 1.5, 2, 3, 4, 6])
    quantized = mx.sign(value) * levels[code] * scale
    return straight_through(x, quantized.reshape(x.shape))


def latent_attention(query, local, global_values, selected):
    length = local.shape[1]
    position = mx.arange(length)
    complete = mx.maximum(0, position + 1 - WINDOW) // STRIDE
    local_mask = ((position[None, :] <= position[:, None]) &
                  (position[None, :] >= complete[:, None] * STRIDE))
    local_scores = query @ local[:, None].swapaxes(-1, -2) / 8
    slope = (2 ** mx.arange(HEADS)).astype(mx.float32)[None, :, None, None] / 256
    local_scores = mx.where(local_mask, local_scores - slope * (position[:, None] - position[None, :]), -mx.inf)
    if global_values.shape[1] == 0:
        return mx.softmax(local_scores, axis=-1) @ local[:, None]
    replay = global_values[mx.arange(local.shape[0])[:, None, None], selected]
    remote_scores = mx.sum(query[..., None, :] * replay[:, None], axis=-1) / 8
    age = position[None, :, None] + 1 - (selected + 1) * STRIDE
    remote_scores = mx.where(selected[:, None] < complete[None, None, :, None],
                             remote_scores - slope * age[:, None], -mx.inf)
    weights = mx.softmax(mx.concatenate([local_scores, remote_scores], axis=-1), axis=-1)
    return (weights[..., :length] @ local[:, None] +
            mx.sum(weights[..., length:, None] * replay[:, None], axis=-2))


def unpack_elr(params):
    off = 0

    def take(*shape):
        nonlocal off
        size = int(np.prod(shape))
        result = params[off:off + size].reshape(shape)
        off += size
        return result

    embed = (take(32, 32), take(32), take(32, 32), take(32))
    beta = (take(WIDTH, WIDTH), take(WIDTH), take(WIDTH))
    entry = tuple(take(WIDTH, 32) for _ in range(4))
    film = [[(take(WIDTH, 32), take(WIDTH, 32), take(WIDTH, 32),
              take(ELR_RANK, 32), take(ELR_RANK, WIDTH), take(WIDTH, ELR_RANK))
             for _ in range(2)] for _ in range(24)]
    if off != params.size:
        raise ValueError("unexpected SAGA ELR size")
    return embed, beta, entry, film


def condition(embed, turn, budget):
    a, ab, b, bb = embed
    angles = np.pi * np.array([turn / budget, budget / MAX_LOOPS])[:, None] * 2 ** np.arange(8)[None]
    features = np.stack([np.sin(angles), np.cos(angles)], axis=-1).astype(np.float32).reshape(32)
    return nn.silu(a @ mx.array(features) + ab) @ b.T + bb


def forward(base, tokens, params=None, budget=1, index_losses=None, balance_losses=None):
    x = base.emb[tokens]
    hybrid = hybrid_matrices(params) if params is not None else None
    writer = {pair[0]: i for i, pair in enumerate(PAIRS)}
    reader = {pair[1]: i for i, pair in enumerate(PAIRS)}
    if params is not None:
        embed, beta, entry, film = unpack_elr(params["elr"])

    def layer_block(x, begin, end, cond):
        for layer in range(begin, end):
            b = f"model.layers.{layer}."

            def modulation(name, sublayer):
                z = rms(x, base.norms[b + name])
                if cond is None:
                    return z, 1
                scale, shift, residual, gate, down, up = film[layer - 8][sublayer]
                z = z * (1 + scale @ cond) + shift @ cond
                return z + ((z @ down.T) * (gate @ cond)) @ up.T, 1 + residual @ cond

            z, scale = modulation("attn_norm", 0)
            y = base.attention(layer, b + "attn.", z)
            if hybrid is not None and (layer in writer or layer in reader):
                local = quant_activation(z) @ hybrid[f"l{layer}.lat"].T
                q = quant_activation(z) @ hybrid[f"l{layer}.q"].T
                main = q[..., :HEADS * LATENT].reshape(*q.shape[:2], HEADS, LATENT).transpose(0, 2, 1, 3)
                if layer in writer:
                    n = local.shape[1] // STRIDE
                    mean = local[:, :n * STRIDE].reshape(local.shape[0], n, STRIDE, LATENT).mean(axis=2)
                    remote = fp4(mean)
                    index = mean.reshape(mean.shape[0], n, INDEX, LATENT // INDEX).mean(axis=-1)
                    rank = q[..., HEADS * LATENT:] @ index.swapaxes(-1, -2)
                    eligible = mx.maximum(0, mx.arange(local.shape[1]) + 1 - WINDOW) // STRIDE
                    visible = mx.arange(n)[None, :] < eligible[:, None]
                    selected = mx.stop_gradient(mx.argsort(-mx.where(visible, rank, -mx.inf), axis=-1)[..., :TOP])
                    if index_losses is not None and n > 0:
                        # Train the index query against detached content
                        # scores. The discrete top-k selection alone has no
                        # gradient to the index projection.
                        relevance = mx.mean(main @ remote[:, None].swapaxes(-1, -2) / 8, axis=1)
                        target = mx.stop_gradient(mx.softmax(mx.where(visible, relevance, -1e9), axis=-1))
                        index_logp = nn.log_softmax(mx.where(visible, rank, -1e9), axis=-1)
                        ce = -mx.sum(target * index_logp, axis=-1)
                        index_losses.append(mx.sum(mx.where(eligible > 0, ce, 0)) /
                                            mx.maximum(1, mx.sum(eligible > 0) * local.shape[0]))
                values = latent_attention(main, local, remote, selected)
                y = y + quant_activation(values.transpose(0, 2, 1, 3).reshape(*q.shape[:2], -1)) @ hybrid[f"l{layer}.out"].T
            x = x + scale * y
            z, scale = modulation("mlp_norm", 1)
            gate, up = mx.split(base.project(b + "mlp.gate_proj", z), 2, axis=-1)
            y = base.project(b + "mlp.down_proj", nn.silu(gate) * up)
            if hybrid is not None and layer in reader:
                group = reader[layer]
                scores = z @ hybrid[f"g{group}.router"].T
                selected_experts = mx.stop_gradient(mx.argsort(-scores, axis=-1)[..., :2])
                route = mx.softmax(mx.take_along_axis(scores, selected_experts, axis=-1), axis=-1)
                if balance_losses is not None:
                    load = mx.mean(selected_experts[..., None] == mx.arange(EXPERT_COUNT), axis=(0, 1, 2))
                    probability = mx.mean(mx.softmax(scores, axis=-1), axis=(0, 1))
                    balance_losses.append(EXPERT_COUNT * mx.sum(mx.stop_gradient(load) * probability))
                for expert in range(EXPERT_COUNT):
                    prefix = f"g{group}.e{expert}."
                    gate, up = mx.split(quant_activation(z) @ hybrid[prefix + "gate"].T, 2, axis=-1)
                    value = quant_activation(nn.silu(gate) * up) @ hybrid[prefix + "down"].T
                    y = y + mx.sum(mx.where(selected_experts == expert, route, 0), axis=-1, keepdims=True) * value
            x = x + y * scale
        return x

    anchor = layer_block(x, 0, 8, None)
    x = anchor
    if params is None:
        x = layer_block(x, 8, LAYERS, None)
    else:
        for turn in range(1, budget + 1):
            cond = condition(embed, turn, budget)
            previous = x
            raw = x + anchor
            gate = mx.sigmoid(raw @ beta[0].T + beta[1]) * nn.softplus(beta[2])
            if turn > 1:
                raw = rms(raw) * (1 + entry[0] @ cond) + entry[1] @ cond + anchor * (entry[2] @ cond)
            proposal = layer_block(raw, 8, 24, cond)
            x = previous + gate * ((turn == 1) + entry[3] @ cond) * (proposal - previous)
        x = layer_block(x, 24, LAYERS, cond)
    return base.project("lm_head", rms(x, base.norms["model.norm"]))


def export(params, root):
    with (root / "elr.bin").open("wb") as out:
        out.write(b"SAGAELR\x01")
        out.write(np.asarray(params["elr"], dtype="<f4").tobytes())
    with (root / "hybrid.bin").open("wb") as out:
        out.write(b"SAGAMIX\x01")
        for key, _, _ in hybrid_layout():
            if key.endswith(".router"):
                out.write(np.asarray(params[key], dtype="<f4").tobytes())
            else:
                scale = float(weight_scale(params[key + ".log_scale"]).item())
                weight = np.asarray(params[key])
                code = (np.clip(np.rint(weight / scale), -1, 1) + 1).astype(np.uint8)
                out.write(pack_t64(code, scale))


def restore_optimizer(opt, params, path):
    opt.init(params)
    saved = mx.load(str(path))

    def restore(node, prefix=""):
        if isinstance(node, dict):
            return {key: restore(value, prefix + key + ".") for key, value in node.items()}
        key = prefix[:-1]
        value = saved.pop(key)
        if value.shape != node.shape:
            raise ValueError("optimizer state shape mismatch: " + key)
        return value

    opt.state = restore(opt.state)
    if saved:
        raise ValueError("unexpected optimizer state fields")


def wiki_windows(path, tokenizer, length, limit):
    import pyarrow.parquet as pq
    from tokenizers import Tokenizer

    tok = Tokenizer.from_file(str(tokenizer))
    windows, pending = [], []
    for chunk in pq.ParquetFile(path).iter_batches(batch_size=128, columns=["text"]):
        texts = [x for x in chunk.column(0).to_pylist() if isinstance(x, str) and x.strip()]
        for row in tok.encode_batch(texts, add_special_tokens=False):
            if not row.ids or any(i < 0 or i >= VOCAB for i in row.ids):
                raise ValueError("invalid Wikipedia token row")
            pending.extend((*row.ids, 2))
            while len(pending) >= length:
                windows.append([1, *pending[:length]])
                del pending[:length]
                if len(windows) >= limit:
                    return np.asarray(windows, dtype=np.int32)
    if not windows:
        raise ValueError(f"no complete training windows in {path}")
    return np.asarray(windows, dtype=np.int32)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("model", "train", "validation", "out"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--test", type=Path, help="independent Parquet test split")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--init", type=Path, help="start from native Go sidecars")
    source.add_argument("--resume", type=Path, help="resume MLX master weights and AdamW state")
    parser.add_argument("--steps", type=int, default=100)
    parser.add_argument("--length", type=int, default=128)
    parser.add_argument("--train-windows", type=int, default=65536)
    parser.add_argument("--eval-windows", type=int, default=16)
    parser.add_argument("--lr", type=float, default=3e-4)
    parser.add_argument("--retention", type=float, default=.1)
    parser.add_argument("--index-loss", type=float, default=.01)
    parser.add_argument("--balance-loss", type=float, default=.01)
    parser.add_argument("--seed", type=int, default=903)
    parser.add_argument("--warmup", type=int, default=0)
    cfg = parser.parse_args()
    if not (2 <= cfg.length <= 2048 and min(cfg.steps, cfg.train_windows, cfg.eval_windows) > 0 and
            np.isfinite(cfg.lr) and cfg.lr > 0 and 0 <= cfg.retention <= 1 and
            0 <= cfg.index_loss <= 1 and 0 <= cfg.balance_loss <= 1 and cfg.warmup >= 0):
        parser.error("invalid token budget or optimizer configuration")
    splits = [cfg.train.resolve(), cfg.validation.resolve()]
    if cfg.test:
        splits.append(cfg.test.resolve())
    if cfg.out.exists() or len(splits) != len(set(splits)):
        parser.error("require a new output directory and a separate validation source")
    tokenizer = cfg.model / "mmfree/tokenizer.json"
    train = wiki_windows(cfg.train, tokenizer, cfg.length, cfg.train_windows)
    validation = wiki_windows(cfg.validation, tokenizer, cfg.length, cfg.eval_windows)
    base = Backbone(cfg.model)
    params = load_sidecars(cfg.init or cfg.resume)

    def measure(weights, budget, windows=validation):
        losses = []
        for window in windows:
            row = mx.array(window[None])
            logits = forward(base, row[:, :-1], weights, budget)
            losses.append(nn.losses.cross_entropy(logits, row[:, 1:], reduction="mean").item())
        return float(np.mean(losses))

    def loss(weights, row, budget, teacher):
        index_losses, balance_losses = [], []
        logits = forward(base, row[:, :-1], weights, budget, index_losses, balance_losses)
        ce = nn.losses.cross_entropy(logits, row[:, 1:], reduction="mean")
        if index_losses:
            ce = ce + cfg.index_loss * sum(index_losses) / len(index_losses)
        if balance_losses:
            ce = ce + cfg.balance_loss * sum(balance_losses) / len(balance_losses)
        if not cfg.retention:
            return ce
        pred = nn.log_softmax(logits, axis=-1)
        kl = mx.mean(mx.sum(mx.exp(teacher) * (teacher - pred), axis=-1))
        return ce + cfg.retention * kl

    rng = np.random.default_rng(cfg.seed)
    opt = optim.AdamW(learning_rate=cfg.lr)
    completed = 0
    if cfg.resume:
        master = mx.load(str(cfg.resume / "master.safetensors"))
        if master.keys() != params.keys() or any(master[k].shape != params[k].shape for k in params):
            raise ValueError("master weights do not match the native sidecars")
        params = master
        state = json.loads((cfg.resume / "optimizer.json").read_text())
        completed = state["steps"]
        rng.bit_generator.state = state["rng"]
        restore_optimizer(opt, params, cfg.resume / "optimizer.safetensors")
    gradient = mx.value_and_grad(loss)
    initial = measure(params, 2)
    print(json.dumps({"initial_two_loop": initial, "base": measure(None, 1)}), flush=True)
    for step in range(cfg.steps):
        row = mx.array(train[rng.integers(len(train))][None])
        step += completed
        budget = 1 if step % 3 == 0 else int(rng.integers(2, MAX_LOOPS + 1))
        teacher = nn.log_softmax(forward(base, row[:, :-1]), axis=-1) if cfg.retention else None
        if teacher is not None:
            mx.eval(teacher)
        value, grads = gradient(params, row, budget, teacher)
        grads, _ = optim.clip_grad_norm(grads, 1.0)
        opt.learning_rate = cfg.lr * min(1., (step + 1) / max(1, cfg.warmup))
        params = opt.apply_gradients(grads, params)
        mx.eval(params, opt.state, value)
        if not np.isfinite(value.item()):
            raise ValueError("nonfinite continued pretraining objective")
        print(json.dumps({"step": step + 1, "loops": budget, "loss": value.item()}), flush=True)

    with tempfile.TemporaryDirectory(dir=cfg.out.parent, prefix=".saga-mlx-") as folder:
        stage = Path(folder) / "checkpoint"
        stage.mkdir()
        export(params, stage)
        mx.save_safetensors(str(stage / "master.safetensors"), params)
        mx.save_safetensors(str(stage / "optimizer.safetensors"), dict(tree_flatten(opt.state)))
        (stage / "optimizer.json").write_text(json.dumps({"steps": completed + cfg.steps,
                                                         "rng": rng.bit_generator.state}) + "\n")
        reloaded = load_sidecars(stage)
        report = {"initial_two_loop": initial, "steps": completed + cfg.steps,
                  "validation": {str(k): measure(reloaded, k) for k in range(1, MAX_LOOPS + 1)},
                  "train_windows": len(train), "validation_windows": len(validation)}
        if cfg.test:
            test = wiki_windows(cfg.test, tokenizer, cfg.length, cfg.eval_windows)
            report["test"] = {"windows": len(test), "base": measure(None, 1, test),
                              "loops": {str(k): measure(reloaded, k, test)
                                        for k in range(1, MAX_LOOPS + 1)}}
        probe = validation[0, :-1]
        logits = forward(base, mx.array(probe[None]), reloaded, 2)[0, -1]
        (stage / "parity.json").write_text(json.dumps({"tokens": probe.tolist(), "logits": logits.tolist()}) + "\n")
        (stage / "training.json").write_text(json.dumps(report, indent=2) + "\n")
        stage.rename(cfg.out)
    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
