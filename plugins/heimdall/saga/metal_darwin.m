//go:build darwin && cgo

#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#define ACCELERATE_NEW_LAPACK
#include <Accelerate/Accelerate.h>
#include <stdint.h>
#if defined(__ARM_FEATURE_DOTPROD)
#include <arm_neon.h>
#endif
// Scratch offsets and FiLM strides match t64.metal.
enum {
    ScratchStride=36120, MaxPrompt=32, MaxHeadBatch=4, Width=2560,
    HeadStride=2*Width+2, HeadPackedStride=Width/4+Width+2,
    AttentionOut=24064, FilmInput=33540,
    FilmRank=16, FilmCond=3*Width+FilmRank, FilmWeights=2*Width*FilmRank
};
typedef struct {
    unsigned blocks, count, sharedInput, rows[3];
} SagaMatvec;

// The beta gate is a dense FP32 matrix-vector product. Accelerate keeps the
// operation on the host while the Metal graph is between loop passes.
void saga_beta(float *out,const float *weights,const float *x) {
    cblas_sgemv(CblasRowMajor,CblasNoTrans,Width,Width,1,weights,Width,x,1,0,out,1);
}

int saga_cpu_experts_available(void) {
#if defined(__ARM_FEATURE_DOTPROD)
    return 1;
#else
    return 0;
#endif
}

// Small routed projections use exact signed-byte dot products on Apple Silicon.
// The ternary value and the GPU's one final float32 scale are unchanged.
void saga_cpu_expert(const void *matrix, const void *input, void *output,
                     unsigned cols, unsigned rows, float scale) {
#if defined(__ARM_FEATURE_DOTPROD)
    const float *x=input;
    float *out=output;
    int8_t packed[Width];
    for (unsigned i=0; i<cols; ++i) packed[i]=(int8_t)x[i];
    for (unsigned row=0; row<rows; ++row) {
        const int8_t *weights=(const int8_t *)matrix+row*cols;
        int32x4_t a=vdupq_n_s32(0), b=a, c=a, d=a;
        for (unsigned i=0; i<cols; i+=64) {
            a=vdotq_s32(a,vld1q_s8(weights+i),vld1q_s8(packed+i));
            b=vdotq_s32(b,vld1q_s8(weights+i+16),vld1q_s8(packed+i+16));
            c=vdotq_s32(c,vld1q_s8(weights+i+32),vld1q_s8(packed+i+32));
            d=vdotq_s32(d,vld1q_s8(weights+i+48),vld1q_s8(packed+i+48));
        }
        int32_t sum=vaddvq_s32(vaddq_s32(vaddq_s32(a,b),vaddq_s32(c,d)));
        out[row]=(float)sum*scale;
    }
#endif
}

@interface SagaT64 : NSObject
@property(strong) id<MTLDevice> device;
@property(strong) id<MTLCommandQueue> queue;
@property(strong) id<MTLComputePipelineState> pipeline;
@property(strong) NSMutableArray<id<MTLComputePipelineState>> *quant;
@property(strong) id<MTLComputePipelineState> project, pair, channels;
@property(strong) id<MTLComputePipelineState> film;
@property(strong) id<MTLComputePipelineState> logits;
@property(strong) id<MTLBuffer> adapter, lookup;
@property(strong) id<MTLBuffer> scratch, state;
@property(strong) NSMutableArray<NSArray<id<MTLBuffer>> *> *layers;
@property(strong) id<MTLBuffer> input, output;
@property BOOL profile;
@property double gpuTime, waitTime;
@end
@implementation SagaT64
@end

void *saga_start(const char *source) {
    @autoreleasepool {
        SagaT64 *s = [SagaT64 new];
        s.device = MTLCreateSystemDefaultDevice();
        if (!s.device) return NULL;
        s.queue = [s.device newCommandQueue];
        NSError *error = nil;
        id<MTLLibrary> lib = [s.device newLibraryWithSource:[NSString stringWithUTF8String:source] options:nil error:&error];
        id<MTLFunction> kernel = [lib newFunctionWithName:@"saga_t64"];
        if (!kernel) { NSLog(@"SAGA Metal library: %@", error); return NULL; }
        s.pipeline = [s.device newComputePipelineStateWithFunction:kernel error:&error];
        s.quant = [NSMutableArray arrayWithCapacity:9];
        for (unsigned op=0;op<=10;op+=(op==0?3:1)) {
            MTLFunctionConstantValues *values = [MTLFunctionConstantValues new];
            [values setConstantValue:&op type:MTLDataTypeUInt atIndex:0];
            id<MTLFunction> fn = [lib newFunctionWithName:@"saga_quant" constantValues:values error:&error];
            id<MTLComputePipelineState> p = fn ? [s.device newComputePipelineStateWithFunction:fn error:&error] : nil;
            if (!p || p.threadExecutionWidth!=32 || p.maxTotalThreadsPerThreadgroup<256) {
                NSLog(@"SAGA Metal quantization stage %u: %@",op,error);
                return NULL;
            }
            [s.quant addObject:p];
        }
        s.project = [s.device newComputePipelineStateWithFunction:[lib newFunctionWithName:@"saga_project"] error:&error];
        s.pair = [s.device newComputePipelineStateWithFunction:[lib newFunctionWithName:@"saga_pair"] error:&error];
        s.channels = [s.device newComputePipelineStateWithFunction:[lib newFunctionWithName:@"saga_channels"] error:&error];
        s.film = [s.device newComputePipelineStateWithFunction:[lib newFunctionWithName:@"saga_film"] error:&error];
        if (!s.film || s.film.threadExecutionWidth!=32 || s.film.maxTotalThreadsPerThreadgroup<256) return NULL;
        if (!s.channels || s.channels.maxTotalThreadsPerThreadgroup<128) return NULL;
        if (!s.pair || s.pair.threadExecutionWidth!=32 || s.pair.maxTotalThreadsPerThreadgroup<128) return NULL;
        if (!s.project || s.project.threadExecutionWidth!=32 || s.project.maxTotalThreadsPerThreadgroup<128) return NULL;
        s.logits = [s.device newComputePipelineStateWithFunction:[lib newFunctionWithName:@"saga_logits_kernel"] error:&error];
        if (!s.logits || s.logits.threadExecutionWidth!=32 || s.logits.maxTotalThreadsPerThreadgroup<128) return NULL;
        s.scratch = [s.device newBufferWithLength:MaxPrompt*ScratchStride*sizeof(float) options:MTLResourceStorageModeShared];
        s.state = [s.device newBufferWithLength:32*2560*sizeof(float) options:MTLResourceStorageModeShared];
        s.layers = [NSMutableArray arrayWithCapacity:32];
        if (!s.scratch || !s.state) return NULL;
        if (!s.pipeline || s.pipeline.threadExecutionWidth != 32 || s.pipeline.maxTotalThreadsPerThreadgroup < 128) {
            NSLog(@"SAGA needs a 32-lane Metal SIMD group: %@", error); return NULL;
        }
        s.input = [s.device newBufferWithLength:MaxHeadBatch*3*2560*sizeof(float) options:MTLResourceStorageModeShared];
        s.output = [s.device newBufferWithLength:MaxHeadBatch*32000*sizeof(float) options:MTLResourceStorageModeShared];
        if (!s.input || !s.output || !s.queue) return NULL;
        return (__bridge_retained void *)s;
    }
}

// T64 interleaves four trits per byte. Store the same 64 weights as two
// nonzero/negative mask pairs so inference can use integer popcounts.
static unsigned saga_pack_byte_mask(uint64_t lanes) {
    // Gather the low bit of each byte into the high byte in lane order.
    return (unsigned)((lanes*UINT64_C(0x0102040810204080))>>56);
}

static void saga_pack_block(uint32_t *out,const unsigned char *packed) {
    uint64_t lower,upper;
    memcpy(&lower,packed,8);
    memcpy(&upper,packed+8,8);
    uint32_t nonzero=0,negative=0;
    const uint64_t lane=UINT64_C(0x0101010101010101);
    #pragma clang loop unroll(full)
    for(unsigned digit=0;digit<4;digit++){
        unsigned shift=2*digit;
        uint64_t l0=(lower>>shift)&lane,l1=(lower>>(shift+1))&lane;
        uint64_t u0=(upper>>shift)&lane,u1=(upper>>(shift+1))&lane;
        uint32_t nz=saga_pack_byte_mask((l0^lane)|l1)|(saga_pack_byte_mask((u0^lane)|u1)<<8);
        uint32_t neg=saga_pack_byte_mask(lane^(l0|l1))|(saga_pack_byte_mask(lane^(u0|u1))<<8);
        if(digit&1){
            out[digit-1]=nonzero|(nz<<16);
            out[digit]=negative|(neg<<16);
        }else{
            nonzero=nz;
            negative=neg;
        }
    }
}

static void saga_pack_activation(uint32_t *out,const float *a,unsigned cols) {
    const uint64_t lane=UINT64_C(0x0101010101010101);
    for(unsigned block=0;block<cols;block+=32){
        uint32_t *p=out+block/4;
        unsigned char bytes[32];
        for(unsigned j=0;j<32;j++)bytes[j]=(unsigned char)(int32_t)a[block+j];
        uint64_t words[4];
        memcpy(words,bytes,sizeof(words));
        for(unsigned plane=0;plane<8;plane++){
            uint32_t mask=0;
            for(unsigned chunk=0;chunk<4;chunk++)
                mask|=saga_pack_byte_mask((words[chunk]>>plane)&lane)<<(8*chunk);
            p[plane]=mask;
        }
    }
}

void *saga_upload(void *device, const void *data, size_t bytes) {
    @autoreleasepool {
        SagaT64 *s = (__bridge SagaT64 *)device;
        // The verified backbone repeats the same half scale in each T64 block.
        // Keep a single aligned header per matrix and a contiguous code stream.
        id<MTLBuffer> w = [s.device newBufferWithLength:16+bytes/18*16 options:MTLResourceStorageModeShared];
        if (!w) return NULL;
        const unsigned char *src=data;
        unsigned char *dst=w.contents;
        memcpy(dst,src,2);
        for (size_t i=0; i<bytes/18; ++i) {
            if (memcmp(src,src+i*18,2)) return NULL;
            saga_pack_block((uint32_t*)(dst+16+i*16),src+i*18+2);
        }
        return (__bridge_retained void *)w;
    }
}

void *saga_upload_floats(void *device, const void *data, size_t bytes) {
    @autoreleasepool {
        SagaT64 *s = (__bridge SagaT64 *)device;
        return (__bridge_retained void *)[s.device newBufferWithBytes:data length:bytes options:MTLResourceStorageModeShared];
    }
}

void saga_expert(void *device,const void *codes,const void *norms) {
    @autoreleasepool {
        SagaT64 *s = (__bridge SagaT64 *)device;
        NSArray *layer = s.layers[31];
        id<MTLBuffer> w = layer[5], n = layer[6];
        for(unsigned i=0;i<Width*6912/64;i++)
            saga_pack_block((uint32_t*)((unsigned char*)w.contents+16+i*16),(const unsigned char*)codes+i*16);
        memcpy(n.contents,norms,(9*2560+6912)*sizeof(float));
    }
}

void saga_profile(void *device,int enable,double *gpu,double *wait) {
    SagaT64 *s = (__bridge SagaT64 *)device;
    *gpu = s.gpuTime;
    *wait = s.waitTime;
    s.profile = enable;
    s.gpuTime = s.waitTime = 0;
}

static BOOL saga_submit(SagaT64 *s,id<MTLCommandBuffer> cmd) {
    BOOL profile=s.profile;
    double begin=profile?CFAbsoluteTimeGetCurrent():0;
    [cmd commit];
    [cmd waitUntilCompleted];
    if(profile){
        s.waitTime+=CFAbsoluteTimeGetCurrent()-begin;
        s.gpuTime+=cmd.GPUEndTime-cmd.GPUStartTime;
    }
    return cmd.status==MTLCommandBufferStatusCompleted;
}

static unsigned saga_record_multiply(SagaT64 *s,id<MTLComputeCommandEncoder> enc,
                                     void *const *weights,unsigned cols,const unsigned *rows,
                                     unsigned count,unsigned groups,BOOL sharedInput) {
    [enc setComputePipelineState:s.pipeline];
    [enc setBuffer:(__bridge id<MTLBuffer>)weights[0] offset:0 atIndex:0];
    [enc setBuffer:s.input offset:0 atIndex:1];
    [enc setBuffer:s.output offset:0 atIndex:2];
    [enc setBuffer:(__bridge id<MTLBuffer>)weights[groups>1?1:0] offset:0 atIndex:5];
    [enc setBuffer:(__bridge id<MTLBuffer>)weights[groups>2?2:0] offset:0 atIndex:6];
    SagaMatvec dims={cols/32,count,sharedInput,{0}};
    unsigned maxRows=0, totalRows=0;
    for (unsigned i=0;i<groups;i++) {
        dims.rows[i]=rows[i];
        maxRows=MAX(maxRows,rows[i]);
        totalRows+=rows[i];
    }
    [enc setBytes:&dims length:sizeof(dims) atIndex:3];
    [enc dispatchThreadgroups:MTLSizeMake((maxRows+7)/8,count,groups) threadsPerThreadgroup:MTLSizeMake(128,1,1)];
    return totalRows;
}

static int saga_multiply(void *device, void *const *weights, const void *x, void *y,
                         unsigned cols, const unsigned *rows, unsigned count, unsigned groups,
                         BOOL sharedInput) {
    @autoreleasepool {
        SagaT64 *s = (__bridge SagaT64 *)device;
        const unsigned vectors=sharedInput?count:groups*count;
        const float *input=x;
        uint32_t *packed=s.input.contents;
        for(unsigned t=0;t<vectors;t++)
            saga_pack_activation(packed+t*cols/4,input+t*cols,cols);
        id<MTLCommandBuffer> cmd = [s.queue commandBuffer];
        id<MTLComputeCommandEncoder> enc = [cmd computeCommandEncoder];
        if (!enc) return 0;
        unsigned totalRows=saga_record_multiply(s,enc,weights,cols,rows,count,groups,sharedInput);
        [enc endEncoding];
        if (!saga_submit(s,cmd)) return 0;
        memcpy(y, s.output.contents, count*totalRows*sizeof(float));
        return 1;
    }
}

int saga_mul(void *device, void *weights, const void *x, void *y, unsigned cols, unsigned rows, unsigned count) {
    return saga_multiply(device, &weights, x, y, cols, &rows, count, 1, NO);
}

int saga_mul_recurrent(void *device, void *f, void *i, void *g, const void *x, void *y, unsigned count) {
    void *weights[] = {f,i,g};
    unsigned rows[]={2560,2560,2560};
    return saga_multiply(device, weights, x, y, 2560, rows, count, 3, NO);
}

int saga_mul_pair(void *device, void *first, void *second, const void *x, void *y,
                  unsigned cols, unsigned firstRows, unsigned secondRows, int shared) {
    void *weights[]={first,second};
    unsigned rows[]={firstRows,secondRows};
    return saga_multiply(device, weights, x, y, cols, rows, 1, 2, shared!=0);
}

void saga_drop(void *object) { @autoreleasepool { (void)CFBridgingRelease(object); } }

int saga_head(void *device,void *weights,void *indices,unsigned rows) {
    @autoreleasepool {
        SagaT64 *s=(__bridge SagaT64 *)device;
        s.adapter=[s.device newBufferWithBytes:weights length:rows*2560 options:MTLResourceStorageModeShared];
        s.lookup=[s.device newBufferWithBytes:indices length:32000*sizeof(int) options:MTLResourceStorageModeShared];
        return s.adapter && s.lookup;
    }
}

void *saga_logits(void *device,void *weights,const void *input,unsigned count) {
    @autoreleasepool {
        SagaT64 *s=(__bridge SagaT64 *)device;
        if (!count || count > MaxHeadBatch) return NULL;
        for(unsigned t=0;t<count;t++){
            const float *a=(const float*)input+t*HeadStride;
            uint32_t *packed=(uint32_t*)s.input.contents+t*HeadPackedStride;
            saga_pack_activation(packed,a,Width);
            memcpy(packed+Width/4,a+Width,(Width+2)*sizeof(float));
        }
        id<MTLCommandBuffer> cmd=[s.queue commandBuffer];
        id<MTLComputeCommandEncoder> enc=[cmd computeCommandEncoder];
        if (!enc) return NULL;
        [enc setComputePipelineState:s.logits];
        [enc setBuffer:(__bridge id<MTLBuffer>)weights offset:0 atIndex:0];
        [enc setBuffer:s.input offset:0 atIndex:1];
        [enc setBuffer:s.output offset:0 atIndex:2];
        [enc setBuffer:s.adapter offset:0 atIndex:3];
        [enc setBuffer:s.lookup offset:0 atIndex:4];
        [enc dispatchThreadgroups:MTLSizeMake(32000/8,count,1) threadsPerThreadgroup:MTLSizeMake(128,1,1)];
        [enc endEncoding];
        if (!saga_submit(s,cmd)) return NULL;
        return s.output.contents;
    }
}

int saga_layer(void *device,void *f,void *i,void *g,void *o,void *gate,void *down,const void *norms) {
    @autoreleasepool {
        SagaT64 *s = (__bridge SagaT64 *)device;
        if (!f || !i || !g || !o || !gate || !down || s.layers.count >= 32) return 0;
        id<MTLBuffer> n = [s.device newBufferWithBytes:norms length:(9*2560+6912)*sizeof(float) options:MTLResourceStorageModeShared];
        if (!n) return 0;
        [s.layers addObject:@[(__bridge id)f,(__bridge id)i,(__bridge id)g,
                              (__bridge id)o,(__bridge id)gate,(__bridge id)down,n]];
        return 1;
    }
}

// Dependent kernels share one encoder and only expose the residual and state
// at block boundaries. Prompt positions have disjoint scratch.
typedef struct {
    void *weights[2];
    unsigned rows[2];
    const float *input;
    float *output;
} SagaAttentionPair;

static int saga_graph(void *device,void *x,void *state,unsigned count,unsigned start,unsigned end,
                      void *film,void *condition,const void *prepared,unsigned firstOp,unsigned endOp,
                      const SagaAttentionPair *pair) {
    @autoreleasepool {
        SagaT64 *s = (__bridge SagaT64 *)device;
        if (s.layers.count != 32 || !count || count>MaxPrompt || start>=end || end>32 ||
            (condition && (!film || start<8))) return 0;
        float *scratch=s.scratch.contents;
        if(prepared){
            memcpy(scratch+FilmInput,prepared,Width*sizeof(float));
            if(firstOp==4)memset(scratch,0,Width*sizeof(float));
        }else{
            for(unsigned j=0;j<count;j++)
                memcpy(scratch+j*ScratchStride,(float*)x+j*Width,Width*sizeof(float));
        }
        size_t stateOffset=start*Width*sizeof(float);
        size_t stateSize=(end-start)*Width*sizeof(float);
        if (state) memcpy((char*)s.state.contents+stateOffset,state,stateSize);
        id<MTLCommandBuffer> cmd = [s.queue commandBuffer];
        id<MTLComputeCommandEncoder> enc = [cmd computeCommandEncoder];
        if (!enc) return 0;
        [enc setBuffer:s.scratch offset:0 atIndex:0];
        [enc setBuffer:s.state offset:0 atIndex:1];
        for (unsigned layer=start;layer<end;layer++) {
            NSArray<id<MTLBuffer>> *buffers=s.layers[layer];
            [enc setBuffer:buffers[6] offset:0 atIndex:2];
            // Forget, input and gate depend only on the layer input. Issue
            // all three together before the recurrent state update.
            [enc setBuffer:buffers[1] offset:0 atIndex:5];
            [enc setBuffer:buffers[2] offset:0 atIndex:6];
            [enc setBuffer:condition?(__bridge id<MTLBuffer>)film:buffers[6]
                     offset:condition?(layer-8)*2*FilmWeights*sizeof(float):0 atIndex:7];
            [enc setBuffer:condition?(__bridge id<MTLBuffer>)condition:buffers[6]
                     offset:condition?(layer-8)*2*FilmCond*sizeof(float):0 atIndex:8];
            for (unsigned op=firstOp;op<endOp;op+=(op==0?3:1)) {
                unsigned args[4]={op,layer,condition!=NULL,0};
                if(op==3 && count>1){
                    unsigned channels[2]={count,layer};
                    [enc setBytes:channels length:sizeof(channels) atIndex:3];
                    [enc setComputePipelineState:s.channels];
                    [enc dispatchThreadgroups:MTLSizeMake(20,1,1) threadsPerThreadgroup:MTLSizeMake(128,1,1)];
                }
                [enc setBytes:args length:sizeof(args) atIndex:3];
                unsigned slot=op==0?0:(op==3 && count>1)?4:op-2;
                if(prepared && (op==0 || op==4)){
                    slot=op==0?7:8;
                }else if(condition && (op==0 || op==4)){
                    [enc setComputePipelineState:s.film];
                    [enc dispatchThreadgroups:MTLSizeMake(count,1,1) threadsPerThreadgroup:MTLSizeMake(256,1,1)];
                    slot=op==0?5:6;
                }
                [enc setComputePipelineState:s.quant[slot]];
                [enc dispatchThreadgroups:MTLSizeMake(op==0?3:1,count,1) threadsPerThreadgroup:MTLSizeMake(256,1,1)];
                [enc setBuffer:buffers[op] offset:0 atIndex:4];
                if(count>1){
                    [enc setComputePipelineState:s.pair];
                    [enc dispatchThreadgroups:MTLSizeMake(op==4?1728:320,op==0?3:1,count/2) threadsPerThreadgroup:MTLSizeMake(128,1,1)];
                }
                if(count%2){
                    if(count>1)[enc setBufferOffset:(count-1)*ScratchStride*sizeof(float) atIndex:0];
                    [enc setComputePipelineState:s.project];
                    [enc dispatchThreadgroups:MTLSizeMake(op==4?1728:320,op==0?3:1,1) threadsPerThreadgroup:MTLSizeMake(128,1,1)];
                    if(count>1)[enc setBufferOffset:0 atIndex:0];
                }
            }
        }
        if(pair){
            saga_pack_activation(s.input.contents,pair->input,Width);
            saga_record_multiply(s,enc,pair->weights,Width,pair->rows,1,2,YES);
        }
        [enc endEncoding];
        if (!saga_submit(s,cmd)) return 0;
        if(pair) memcpy(pair->output,s.output.contents,(pair->rows[0]+pair->rows[1])*sizeof(float));
        unsigned out=prepared && endOp==4?AttentionOut:0;
        for(unsigned j=0;j<count;j++)
            memcpy((float*)x+j*Width,scratch+j*ScratchStride+out,Width*sizeof(float));
        if (state) memcpy(state,(char*)s.state.contents+stateOffset,stateSize);
        return 1;
    }
}

int saga_block(void *device,void *x,void *state,unsigned count,unsigned start,unsigned end,void *film,void *condition) {
    if(start>=32)return 0;
    void *stateSlice=state?(float*)state+start*Width:NULL;
    return saga_graph(device,x,stateSlice,count,start,end,film,condition,NULL,0,6,NULL);
}

int saga_sublayer(void *device,void *out,const void *z,void *state,unsigned layer) {
    return saga_graph(device,out,state,1,layer,layer+1,NULL,NULL,z,state?0:4,state?4:6,NULL);
}

int saga_hybrid_attention(void *device,void *out,const void *z,void *state,unsigned layer,
                          void *query,void *kv,unsigned queryRows,unsigned kvRows,
                          const float *input,float *output) {
    SagaAttentionPair pair={{query,kv},{queryRows,kvRows},input,output};
    return saga_graph(device,out,state,1,layer,layer+1,NULL,NULL,z,0,4,&pair);
}

int saga_token(void *device,void *x,void *state,unsigned count) {
    return saga_block(device,x,state,count,0,32,NULL,NULL);
}
