//go:build !nolocalllm && (windows || yzma)

package localllm

import (
	"fmt"

	"github.com/hybridgroup/yzma/pkg/llama"
)

// Set only the options owned by NornicDB. Preserve backend defaults for
// newly added fields, including the experimental MoE cache.
func configureYzmaContext(p *llama.ContextParams, features ContextFeatures, size, batch, threads int, embeddings bool) {
	p.NCtx, p.NBatch, p.NUbatch = uint32(size), uint32(batch), uint32(batch)
	if threads > 0 {
		p.NThreads, p.NThreadsBatch = int32(threads), int32(threads)
	}
	p.CtxType = llama.ContextType(features.CtxType)
	p.PoolingType = llama.PoolingType(features.PoolingType)
	p.AttentionType = llama.AttentionType(features.AttentionType)
	p.FlashAttentionType = llama.FlashAttentionType(features.FlashAttn)
	p.Embeddings = 0
	if embeddings {
		p.Embeddings = 1
	}
}

func processYzmaTokens(ctx llama.Context, batch llama.BatchExt, kind llama.ProcessType, tokens []llama.Token, start int) error {
	if err := llama.BatchExtClear(batch); err != nil {
		return err
	}
	for i, token := range tokens {
		idx, err := llama.BatchExtAddToken(batch, 0, token)
		if err != nil {
			return err
		}
		if err = llama.BatchExtSetPos(batch, idx, llama.Pos(start+i)); err != nil {
			return err
		}
		if kind == llama.ProcessTypeEncode {
			err = llama.BatchExtSetOutputEmbd(batch, idx, true)
		} else {
			err = llama.BatchExtSetOutputLogits(batch, idx, i == len(tokens)-1)
		}
		if err != nil {
			return err
		}
	}
	status, err := llama.Process(ctx, kind, batch)
	if err != nil {
		return err
	}
	if status != 0 {
		return fmt.Errorf("llama_process returned %d at position %d", status, start)
	}
	return nil
}

// Match tokenize_rerank_pair on the native backend. The model vocabulary
// determines whether to put EOS, SEP, or both between the two inputs.
func yzmaPairTokens(vocab llama.Vocab, query, document string) []llama.Token {
	q, d := llama.Tokenize(vocab, query, false, true), llama.Tokenize(vocab, document, false, true)
	tokens := make([]llama.Token, 0, len(q)+len(d)+4)
	if llama.VocabGetAddBOS(vocab) {
		tokens = append(tokens, llama.VocabBOS(vocab))
	}
	tokens = append(tokens, q...)
	eos := llama.VocabEOS(vocab)
	if eos == llama.TokenNull {
		eos = llama.VocabSEP(vocab)
	}
	addEOS := llama.VocabGetAddEOS(vocab)
	if addEOS {
		tokens = append(tokens, eos)
	}
	if llama.VocabGetAddSEP(vocab) {
		tokens = append(tokens, llama.VocabSEP(vocab))
	}
	tokens = append(tokens, d...)
	if addEOS {
		tokens = append(tokens, eos)
	}
	return tokens
}
