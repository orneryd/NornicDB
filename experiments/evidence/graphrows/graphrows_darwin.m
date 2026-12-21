//go:build graphmetal && cgo

#import <Metal/Metal.h>
#import <Foundation/Foundation.h>

// Immutable pipelines and weights. Each command owns its scratch buffers.
typedef struct GRBackend {
    id<MTLDevice> device;
    id<MTLCommandQueue> queue;
    id<MTLBuffer> model;
    id<MTLComputePipelineState> kernels[6];
} GRBackend;

void grClose(GRBackend *b){
    for(int j=0;j<6;j++) [b->kernels[j] release];
    [b->model release]; [b->queue release]; [b->device release]; free(b);
}

GRBackend *grOpen(const char *source,const void *weights,size_t size,char *error){
    @autoreleasepool {
        GRBackend *b=calloc(1,sizeof(*b));
        if(!b)return NULL;
        b->device=MTLCreateSystemDefaultDevice();
        b->queue=[b->device newCommandQueue];
        b->model=[b->device newBufferWithBytes:weights length:size options:MTLResourceStorageModeShared];
        NSError *err=nil;
        MTLCompileOptions *opts=[[[MTLCompileOptions alloc] init] autorelease];
        #if __MAC_OS_X_VERSION_MAX_ALLOWED >= 150000
        if (@available(macOS 15.0,*)) {
            opts.mathMode=MTLMathModeSafe;
            opts.mathFloatingPointFunctions=MTLMathFloatingPointFunctionsPrecise;
        }
        else
#endif
        {
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
            opts.fastMathEnabled=NO;
#pragma clang diagnostic pop
        }
        id<MTLLibrary> library=[b->device newLibraryWithSource:[NSString stringWithUTF8String:source] options:opts error:&err];
        NSArray *names=@[@"rms",@"quant",@"ternary",@"recur",@"swiglu",@"plusResidual"];
        BOOL ok=b->queue && b->model && library;
        for(int j=0;ok && j<6;j++){
            id<MTLFunction> f=[library newFunctionWithName:names[j]];
            if(f)b->kernels[j]=[b->device newComputePipelineStateWithFunction:f error:&err];
            [f release];
            ok=b->kernels[j] && b->kernels[j].threadExecutionWidth==32;
        }
        [library release];
        if(!ok){
            snprintf(error,2048,"%s",err?err.localizedDescription.UTF8String:"missing device, memory or 32-lane support");
            grClose(b);return NULL;
        }
        return b;
    }
}
const char *grName(GRBackend *b){@autoreleasepool {return strdup(b->device.name.UTF8String);}}

typedef id<MTLBuffer> Buf;
typedef id<MTLComputeCommandEncoder> Encoder;
static void dispatchGR(GRBackend *b,Encoder e,int kernel,uint x,uint y){
    [e setComputePipelineState:b->kernels[kernel]];
    [e dispatchThreadgroups:MTLSizeMake(x,y,1) threadsPerThreadgroup:MTLSizeMake(32,1,1)];
}
static void rmsGR(GRBackend *b,Encoder e,Buf x,Buf dst,Buf add,uint off,uint n){
    uint residual=add!=nil;
    [e setBuffer:x offset:0 atIndex:0];
    [e setBuffer:b->model offset:off atIndex:1];
    [e setBuffer:dst offset:0 atIndex:2];
    [e setBuffer:add?:x offset:0 atIndex:3];
    [e setBytes:&residual length:4 atIndex:4];
    dispatchGR(b,e,0,n,1);
}

// Consume a projection in the pinned order norm, scale, packed ternary rows.
static uint projGR(GRBackend *b,Encoder e,Buf x,Buf dst,Buf q,Buf scales,uint off,uint n,uint in,uint out,uint first){
    [e setBuffer:x offset:first*in*4 atIndex:0];
    [e setBuffer:b->model offset:off atIndex:1];
    [e setBuffer:q offset:0 atIndex:2];
    [e setBuffer:scales offset:0 atIndex:3];
    [e setBytes:&in length:4 atIndex:4];
    dispatchGR(b,e,1,n,1);
    off+=4*in;
    uint shape[]={in/4,out};
    [e setBuffer:q offset:0 atIndex:0];
    [e setBuffer:b->model offset:off+4 atIndex:1];
    [e setBuffer:dst offset:0 atIndex:2];
    [e setBuffer:b->model offset:off atIndex:4];
    [e setBytes:shape length:8 atIndex:5];
    dispatchGR(b,e,2,out,n);
    return off+4+out*in/4;
}

int grRun(GRBackend *b,uint *ids,uint n,float *state,float *scores,char *error){
    @autoreleasepool {
        const uint d=1024, h=2816, vocab=32000;
        if(!n || n>512)return 0;
        uint sizes[]={n*d,n*d,n*d,n*d,n*d,n*d,n*2*h,n*h,n*h/4,n,24*d,vocab};
        Buf buf[12];
        for(int j=0;j<12;j++){
            buf[j]=[[b->device newBufferWithLength:sizes[j]*4 options:MTLResourceStorageModeShared] autorelease];
            if(!buf[j])return 0;
        }
        Buf x=buf[0], z=buf[1], i=buf[2], f=buf[3], g=buf[4], tmp=buf[5], up=buf[6],
            mid=buf[7], q=buf[8], scales=buf[9], history=buf[10], head=buf[11];
        for(uint j=0;j<n;j++){
            if(ids[j]>=vocab)return 0;
            memcpy((float*)x.contents+j*d,(float*)b->model.contents+ids[j]*d,4*d);
        }
        if(state)memcpy(history.contents,state,24*d*4);
        else memset(history.contents,0,24*d*4);
        id<MTLCommandBuffer> cmd=[b->queue commandBuffer];
        Encoder e=[cmd computeCommandEncoder];
        if(!e)return 0;
        uint off=vocab*d*4;
        for(uint j=0;j<24;j++){
            uint lower=off;
            rmsGR(b,e,x,z,nil,off+d*4,n);off+=d*8;
            off=projGR(b,e,z,i,q,scales,off,n,d,d,0);
            off=projGR(b,e,z,f,q,scales,off,n,d,d,0);
            off=projGR(b,e,z,tmp,q,scales,off,n,d,d,0);
            rmsGR(b,e,tmp,g,nil,off,n);off+=d*4;
            uint args[]={n,j};
            [e setBuffer:i offset:0 atIndex:0];
            [e setBuffer:f offset:0 atIndex:1];
            [e setBuffer:g offset:0 atIndex:2];
            [e setBuffer:b->model offset:lower atIndex:3];
            [e setBuffer:history offset:j*d*4 atIndex:4];
            [e setBytes:args length:8 atIndex:5];
            dispatchGR(b,e,3,d/32,1);
            off=projGR(b,e,g,tmp,q,scales,off,n,d,d,0);
            rmsGR(b,e,x,z,tmp,off,n);off+=d*4;
            off=projGR(b,e,z,up,q,scales,off,n,d,2*h,0);
            [e setBuffer:up offset:0 atIndex:0];
            [e setBuffer:mid offset:0 atIndex:1];
            dispatchGR(b,e,4,n*h/32,1);
            off=projGR(b,e,mid,tmp,q,scales,off,n,h,d,0);
            [e setBuffer:x offset:0 atIndex:0];
            [e setBuffer:tmp offset:0 atIndex:1];
            dispatchGR(b,e,5,n*d/32,1);
        }
        rmsGR(b,e,x,z,nil,off,n);off+=d*4;
        off=projGR(b,e,z,head,q,scales,off,1,d,vocab,n-1);
        [e endEncoding];
        if(off!=b->model.length)return 0;
        [cmd commit];[cmd waitUntilCompleted];
        if(cmd.status!=MTLCommandBufferStatusCompleted){
            snprintf(error,2048,"%s",cmd.error.localizedDescription.UTF8String);return 0;
        }
        memcpy(scores,head.contents,vocab*4);
        if(state)memcpy(state,history.contents,24*d*4);
        return 1;
    }
}
