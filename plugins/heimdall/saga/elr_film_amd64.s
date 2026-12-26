//go:build amd64 && !nosimd && !cgovulkan

#include "textflag.h"

// Eight independent left-to-right dot products. Do not contract the
// multiply and add, or mix the residual into the accumulator.
TEXT ·orderedFiLMProject(SB), NOSPLIT, $0-41
    MOVQ out+0(FP), DI
    MOVQ weights+8(FP), SI
    MOVQ input+16(FP), DX
    MOVQ blocks+24(FP), R8
    MOVQ cols+32(FP), R9
    MOVBLZX add+40(FP), R10

block:
    VXORPS Y0, Y0, Y0
    XORQ AX, AX
column:
    VBROADCASTSS (DX)(AX*4), Y1
    VMULPS (SI), Y1, Y1
    VADDPS Y1, Y0, Y0
    ADDQ $32, SI
    INCQ AX
    CMPQ AX, R9
    JNE column
    TESTL R10, R10
    JZ store
    VADDPS (DI), Y0, Y0
store:
    VMOVUPS Y0, (DI)
    ADDQ $32, DI
    DECQ R8
    JNZ block
    VZEROUPPER
    RET
