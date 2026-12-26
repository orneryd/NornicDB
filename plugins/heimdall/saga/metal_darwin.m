//go:build darwin && cgo

#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
enum { ScratchStride=33540, MaxPrompt=32, MaxHeadBatch=4, HeadStride=5124 };
typedef struct {
    unsigned rowBytes, count, sharedInput, rows[3];
} SagaMatvec;

@interface SagaT64 : NSObject
@property(strong) id<MTLDevice> device;
@property(strong) id<MTLCommandQueue> queue;
@property(strong) id<MTLComputePipelineState> pipeline;
@property(strong) NSMutableArray<id<MTLComputePipelineState>> *quant;
@property(strong) id<MTLComputePipelineState> project, pair, channels;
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
        s.quant = [NSMutableArray arrayWithCapacity:5];
        for (unsigned op=0;op<=6;op+=(op==0?3:1)) {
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
            memcpy(dst+16+i*16,src+i*18+2,16);
        }
        return (__bridge_retained void *)w;
    }
}

void saga_expert(void *device,const void *codes,const void *norms) {
    @autoreleasepool {
        SagaT64 *s = (__bridge SagaT64 *)device;
        NSArray *layer = s.layers[31];
        id<MTLBuffer> w = layer[5], n = layer[6];
        memcpy((unsigned char *)w.contents+16,codes,2560*6912/4);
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

static int saga_multiply(void *device, void *const *weights, const void *x, void *y,
                         unsigned cols, const unsigned *rows, unsigned count, unsigned groups,
                         BOOL sharedInput) {
    @autoreleasepool {
        SagaT64 *s = (__bridge SagaT64 *)device;
        const unsigned vectors=sharedInput?count:groups*count;
        const float *input=x;
        _Float16 *packed=s.input.contents;
        float bias[3*MaxHeadBatch];
        for(unsigned t=0;t<vectors;t++){
            float sum=0;
            for(unsigned block=0;block<cols;block+=64){
                const float *a=input+t*cols+block;
                _Float16 *p=packed+t*cols+block;
                for(unsigned j=0;j<16;j++){
                    p[4*j]=a[j];
                    p[4*j+1]=a[16+j]*0.25f;
                    p[4*j+2]=a[32+j]*0.0625f;
                    p[4*j+3]=a[48+j]*0.015625f;
                    sum+=a[j]+a[16+j]+a[32+j]+a[48+j];
                }
            }
            bias[t]=sum;
        }
        id<MTLCommandBuffer> cmd = [s.queue commandBuffer];
        id<MTLComputeCommandEncoder> enc = [cmd computeCommandEncoder];
        if (!enc) return 0;
        [enc setComputePipelineState:s.pipeline];
        [enc setBuffer:(__bridge id<MTLBuffer>)weights[0] offset:0 atIndex:0];
        [enc setBuffer:s.input offset:0 atIndex:1];
        [enc setBuffer:s.output offset:0 atIndex:2];
        [enc setBuffer:(__bridge id<MTLBuffer>)weights[groups>1?1:0] offset:0 atIndex:5];
        [enc setBuffer:(__bridge id<MTLBuffer>)weights[groups>2?2:0] offset:0 atIndex:6];
        SagaMatvec dims={cols/4,count,sharedInput,{0}};
        unsigned maxRows=0, totalRows=0;
        for (unsigned i=0;i<groups;i++) {
            dims.rows[i]=rows[i];
            maxRows=MAX(maxRows,rows[i]);
            totalRows+=rows[i];
        }
        [enc setBytes:&dims length:sizeof(dims) atIndex:3];
        [enc setBytes:bias length:vectors*sizeof(float) atIndex:4];
        [enc dispatchThreadgroups:MTLSizeMake((maxRows+7)/8,count,groups) threadsPerThreadgroup:MTLSizeMake(128,1,1)];
        [enc endEncoding];
        BOOL profile = s.profile;
        double begin = profile ? CFAbsoluteTimeGetCurrent() : 0;
        [cmd commit];
        [cmd waitUntilCompleted];
        if (profile) {
            s.waitTime += CFAbsoluteTimeGetCurrent() - begin;
            s.gpuTime += cmd.GPUEndTime - cmd.GPUStartTime;
        }
        if (cmd.status != MTLCommandBufferStatusCompleted) return 0;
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

int saga_mul_pair(void *device, void *first, void *second, const void *x, void *y, unsigned cols, unsigned firstRows, unsigned secondRows) {
    void *weights[]={first,second};
    unsigned rows[]={firstRows,secondRows};
    return saga_multiply(device, weights, x, y, cols, rows, 1, 2, YES);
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

int saga_logits(void *device,void *weights,const void *input,unsigned count,void *out) {
    @autoreleasepool {
        SagaT64 *s=(__bridge SagaT64 *)device;
        if (!count || count > MaxHeadBatch) return 0;
        memcpy(s.input.contents,input,count*HeadStride*sizeof(float));
        id<MTLCommandBuffer> cmd=[s.queue commandBuffer];
        id<MTLComputeCommandEncoder> enc=[cmd computeCommandEncoder];
        if (!enc) return 0;
        [enc setComputePipelineState:s.logits];
        [enc setBuffer:(__bridge id<MTLBuffer>)weights offset:0 atIndex:0];
        [enc setBuffer:s.input offset:0 atIndex:1];
        [enc setBuffer:s.output offset:0 atIndex:2];
        [enc setBuffer:s.adapter offset:0 atIndex:3];
        [enc setBuffer:s.lookup offset:0 atIndex:4];
        [enc dispatchThreadgroups:MTLSizeMake(32000/8,count,1) threadsPerThreadgroup:MTLSizeMake(128,1,1)];
        [enc endEncoding];
        [cmd commit];
        [cmd waitUntilCompleted];
        if (cmd.status!=MTLCommandBufferStatusCompleted) return 0;
        memcpy(out,s.output.contents,count*32000*sizeof(float));
        return 1;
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

// A serial compute encoder orders dependent kernels without a host round trip.
// Prompt positions have disjoint scratch. Only the per-channel recurrence
// crosses positions; single-token generation still uses the original kernel.
int saga_token(void *device,void *x,void *state,unsigned count) {
    @autoreleasepool {
        SagaT64 *s = (__bridge SagaT64 *)device;
        if (s.layers.count != 32 || !count || count>MaxPrompt) return 0;
        for(unsigned j=0;j<count;j++)
            memcpy((float*)s.scratch.contents+j*ScratchStride,(float*)x+j*2560,2560*sizeof(float));
        if (state) memcpy(s.state.contents,state,32*2560*sizeof(float));
        id<MTLCommandBuffer> cmd = [s.queue commandBuffer];
        id<MTLComputeCommandEncoder> enc = [cmd computeCommandEncoder];
        if (!enc) return 0;
        [enc setBuffer:s.scratch offset:0 atIndex:0];
        [enc setBuffer:s.state offset:0 atIndex:1];
        unsigned layer=0;
        for (NSArray<id<MTLBuffer>> *buffers in s.layers) {
            [enc setBuffer:buffers[6] offset:0 atIndex:2];
            // Forget, input and gate depend only on the layer input. Issue
            // all three together before the recurrent state update.
            [enc setBuffer:buffers[1] offset:0 atIndex:5];
            [enc setBuffer:buffers[2] offset:0 atIndex:6];
            for (unsigned op=0;op<6;op+=(op==0?3:1)) {
                unsigned args[2]={op,layer};
                if(op==3 && count>1){
                    unsigned channels[2]={count,layer};
                    [enc setBytes:channels length:sizeof(channels) atIndex:3];
                    [enc setComputePipelineState:s.channels];
                    [enc dispatchThreadgroups:MTLSizeMake(20,1,1) threadsPerThreadgroup:MTLSizeMake(128,1,1)];
                }
                [enc setBytes:args length:sizeof(args) atIndex:3];
                unsigned slot=op==0?0:(op==3 && count>1)?4:op-2;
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
            layer++;
        }
        [enc endEncoding];
        [cmd commit];
        [cmd waitUntilCompleted];
        if (cmd.status!=MTLCommandBufferStatusCompleted) return 0;
        for(unsigned j=0;j<count;j++)
            memcpy((float*)x+j*2560,(float*)s.scratch.contents+j*ScratchStride,2560*sizeof(float));
        if (state) memcpy(state,s.state.contents,32*2560*sizeof(float));
        return 1;
    }
}
