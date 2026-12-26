#include <metal_stdlib>
using namespace metal;

// Shared scratch: residual, forget/input/gate, paired MLP, attention output,
// integral activations and a single dequantization scale.
constant uint D=2560, F=2560, I=5120, G=7680, PAIR=10240, OUT=24064, Q=26624, SCALE=33536;

inline float dialogueShift(device const char *delta, device const float *x, int index, uint lane) {
    if(index<0) return 0;
    float shift=0;
    for(uint j=lane;j<D;j+=32)shift+=float(delta[index*D+j])*x[j];
    return simd_sum(shift);
}

kernel void saga_logits_kernel(device const uchar *w [[buffer(0)]],
                               device const float *x [[buffer(1)]],
                               device float *y [[buffer(2)]],
                               device const char *delta [[buffer(3)]],
                               device const int *lookup [[buffer(4)]],
                               uint2 group [[threadgroup_position_in_grid]],
                               uint simd [[simdgroup_index_in_threadgroup]],
                               uint lane [[thread_index_in_simdgroup]]) {
    uint row=2*(4*group.x+simd);
    x+=group.y*5124;
    float4 params=((device const float4 *)x)[1280];
    device const float4 *a=(device const float4 *)x;
    device const uchar *codes=w+16+row*640;
    const uint4 masks=uint4(3,12,48,192);
    float2 acc=0;
    #pragma clang loop unroll_count(4)
    for(uint j=lane;j<640;j+=32){
        float4 activation=a[j];
        acc.x+=dot(activation,float4(uint4(codes[j])&masks));
        acc.y+=dot(activation,float4(uint4(codes[j+640])&masks));
    }
    float scale=float(as_type<half>(ushort(w[0]|(ushort(w[1])<<8))));
    float2 score=(simd_sum(acc)-params.x)*scale*params.y;
    int2 idx=int2(lookup[row],lookup[row+1])-1;
    float2 shift=float2(dialogueShift(delta,x+D,idx.x,lane),dialogueShift(delta,x+D,idx.y,lane));
    if(lane==0){
        // Preserve the unadapted score even if the adapter scale overflows.
        y[group.y*32000+row]=idx.x<0?score.x:score.x+shift.x*params.z;
        y[group.y*32000+row+1]=idx.y<0?score.y:score.y+shift.y*params.z;
    }
}
inline float reduce256(float v, uint tid, threadgroup float *temp, bool peak) {
    float r = peak ? simd_max(v) : simd_sum(v);
    if ((tid&31)==0) temp[tid/32]=r;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    float a=(tid&31)<8 ? temp[tid&31] : 0.0f;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    return peak ? simd_max(a) : simd_sum(a);
}
inline float logistic(float v) { return 1.0f/(1.0f+exp(-v)); }

constant uint stage [[function_constant(0)]];
constant uint stride=33540;
inline float updateState(float prev,float lo,float forget,float u){
    float f=lo+(1.0f-lo)*logistic(forget);
    return f*prev+(1.0f-f)*u*logistic(u);
}

// Each channel is independent. Keep its state in a register through the
// prompt and reuse the consumed forget vector for the per-token states.
kernel void saga_channels(device float *s [[buffer(0)]],
                          device float *state [[buffer(1)]],
                          device const float *n [[buffer(2)]],
                          constant uint2 &args [[buffer(3)]],
                          uint j [[thread_position_in_grid]]) {
    uint idx=args.y*D+j;
    float lo=n[8*D+j],h=state[idx];
    for(uint t=0;t<args.x;t++){
        device float *p=s+t*stride;
        h=updateState(h,lo,p[F+j],p[I+j]);
        p[F+j]=h;
    }
    state[idx]=h;
}
kernel void saga_quant(device float *s [[buffer(0)]],
                       device float *state [[buffer(1)]],
                       device const float *n [[buffer(2)]],
                       constant uint2 &args [[buffer(3)]],
                       uint2 grid [[threadgroup_position_in_grid]],
                       uint tid [[thread_index_in_threadgroup]]) {
    threadgroup float temp[8];
    uint group=grid.x;
    s+=grid.y*stride;
    // Stage 6 consumes the states produced by saga_channels for a prompt.
    uint op=stage==0?group:stage==6?3:stage;
    // Before the MLP, its unused scratch holds two extra quantized vectors.
    uint dest=group==0?Q:PAIR+(group-1)*D;
    uint meta=group==0?SCALE:PAIR+2*D+group*2;
    uint count=stage==5?6912:D;
    uint base=(op<3?op+1:op==3?5:op==4?7:9)*D;
    float v[27];
    float sum=0;
    for(uint j=tid,k=0;j<count;j+=256,k++){
        float a;
        if (op==5) {
            float gate=s[PAIR+j];
            a=gate*logistic(gate)*s[PAIR+6912+j];
        } else if(op==3) {
            a=s[G+j];
        } else {
            if(op==4) s[j]+=s[OUT+j];
            a=s[j];
        }
        v[k]=a;
        sum+=a*a;
    }
    if(op!=5){
        float inv=rsqrt(reduce256(sum,tid,temp,false)/float(D)+1e-6f);
        sum=0;
        for(uint j=tid,k=0;j<D;j+=256,k++){
            float a=v[k]*inv*n[(op==3?4:op==4?6:0)*D+j];
            if(op==3){
                uint idx=args.y*D+j;
                float h=s[F+j];
                if(stage==3){
                    h=updateState(state[idx],n[8*D+j],h,s[I+j]);
                    state[idx]=h;
                }
                a*=h*logistic(h);
            }
            v[k]=a;
            sum+=a*a;
        }
    }
    float inv=rsqrt(reduce256(sum,tid,temp,false)/float(count)+1e-8f);
    float peak=0;
    for(uint j=tid,k=0;j<count;j+=256,k++){
        v[k]*=inv*n[base+j];
        peak=max(peak,abs(v[k]));
    }
    peak=reduce256(peak,tid,temp,true);
    if(tid==0)s[meta]=peak/127.0f;
    float factor=peak>0?127.0f/peak:0;
    // Move the bit shifts to the shared activation vector. A byte contains
    // four digits separated by 16 columns. Dotting the masked fields against
    // these power-of-four scaled values gives the unsigned product exactly.
    float offset=0;
    for(uint j=tid,k=0;j<count;j+=256,k++){
        float a=rint(v[k]*factor);
        offset+=a;
        uint plane=(j>>4)&3;
        ((device half*)(s+dest))[(j&~63u)+4*(j&15)+plane]=half(a/float(1u<<(2*plane)));
    }
    float bias=reduce256(offset,tid,temp,false);
    if(tid==0)s[meta+1]=bias;
}

// Specialize only the inner dot product. Keep one shared floating-point
// rescale and residual update for every projection stage.
template<uint bytes>
inline float2 packedRows(device const uchar *first,device const uchar *second,
                         device const half4 *activations,uint lane,uint size=bytes){
    float2 total=0;
    // Each four-term sum is integral with magnitude <= 4*2*127, exactly
    // representable in half. Accumulate across bytes and lanes in float.
    const uchar4 masks=uchar4(3,12,48,192);
    #pragma clang loop unroll_count(4)
    for(uint j=lane;j<size;j+=32){
        half4 a=activations[j];
        total.x+=float(dot(a,half4(uchar4(first[j])&masks)));
        total.y+=float(dot(a,half4(uchar4(second[j])&masks)));
    }
    return total;
}

// Decode two rows per SIMD group, sharing the packed activation loads.
// Every masked dot and subsequent sum is integral and exact in its type.
struct SagaMatvec {
    uint rowBytes, count, sharedInput, rows[3];
};

kernel void saga_t64(device const uchar *primary [[buffer(0)]],
                     device const half4 *x [[buffer(1)]],
                     device float *y [[buffer(2)]],
                     constant SagaMatvec &dims [[buffer(3)]],
                     device const float *bias [[buffer(4)]],
                     device const uchar *secondary [[buffer(5)]],
                     device const uchar *tertiary [[buffer(6)]],
                     uint3 group [[threadgroup_position_in_grid]],
                     uint simd [[simdgroup_index_in_threadgroup]],
                     uint lane [[thread_index_in_simdgroup]]) {
    uint bytes=dims.rowBytes, count=dims.count, rows=dims.rows[group.z];
    uint row=2*(4*group.x+simd);
    if(row>=rows) return;
    uint input=(dims.sharedInput?0:group.z*count)+group.y;
    device const half4 *a=x+input*bytes;
    device const uchar *w=group.z==0?primary:group.z==1?secondary:tertiary;
    device const uchar *first=w+16+row*bytes;
    device const uchar *second=first+(row+1<rows?bytes:0);
    float2 total;
    if(bytes==640) total=packedRows<640>(first,second,a,lane);
    else if(bytes==1728) total=packedRows<1728>(first,second,a,lane);
    else total=packedRows<0>(first,second,a,lane,bytes);
    float2 result=simd_sum(total)-bias[input];
    if(lane==0){
        float scale=float(as_type<half>(ushort(w[0]|(ushort(w[1])<<8))));
        uint previousRows=(group.z>0?dims.rows[0]:0)+(group.z>1?dims.rows[1]:0);
        uint out=previousRows*count+group.y*rows+row;
        y[out]=result.x*scale;
        if(row+1<rows) y[out+1]=result.y*scale;
    }
}

template<uint bytes>
inline float4 pairedRows(device const uchar *start,device const half4 *a,uint lane){
    float4 total=0;
    const uchar4 masks=uchar4(3,12,48,192);
    #pragma clang loop unroll_count(4)
    for(uint j=lane;j<bytes;j+=32){
        half4 x=a[j],y=a[j+stride/2];
        half4 u=half4(uchar4(start[j])&masks);
        half4 v=half4(uchar4(start[j+bytes])&masks);
        total+=float4(dot(x,u),dot(x,v),dot(y,u),dot(y,v));
    }
    return total;
}

kernel void saga_pair(device float *s [[buffer(0)]],
                      constant uint2 &args [[buffer(3)]],
                      device const uchar *primary [[buffer(4)]],
                      device const uchar *input [[buffer(5)]],
                      device const uchar *gate [[buffer(6)]],
                      uint3 grid [[threadgroup_position_in_grid]],
                      uint simd [[simdgroup_index_in_threadgroup]],
                      uint lane [[thread_index_in_simdgroup]]) {
    uint row=grid.x*4+simd, group=grid.y;
    s+=grid.z*2*stride;
    uint op=args.x+group, bytes=op==5?1728:640;
    uint dest=group==0?Q:PAIR+(group-1)*D;
    uint meta=group==0?SCALE:PAIR+2*D+group*2;
    device const uchar *w=group==0?primary:group==1?input:gate;
    device const half4 *a=(device const half4*)(s+dest);
    device const uchar *start=w+16+(2*row)*bytes;
    float4 total=op==5?pairedRows<1728>(start,a,lane):pairedRows<640>(start,a,lane);
    float4 sums=simd_sum(total);
    if(lane==0){
        float scale=float(as_type<half>(ushort(w[0]|(ushort(w[1])<<8))));
        for(uint t=0;t<2;t++){
            device float *p=s+t*stride;
            float2 result=(t==0?sums.xy:sums.zw)-p[meta+1];
            result*=scale*p[meta];
            uint j=2*row;
            if(op==5){p[j]+=result.x;p[j+1]+=result.y;}
            else{
                j+=op<3?F+op*D:op==3?OUT:PAIR;
                p[j]=result.x;p[j+1]=result.y;
            }
        }
    }
}

kernel void saga_project(device float *s [[buffer(0)]],
                         constant uint2 &args [[buffer(3)]],
                         device const uchar *primary [[buffer(4)]],
                         device const uchar *input [[buffer(5)]],
                         device const uchar *gate [[buffer(6)]],
                         uint3 grid [[threadgroup_position_in_grid]],
                         uint simd [[simdgroup_index_in_threadgroup]],
                         uint lane [[thread_index_in_simdgroup]]) {
    uint row=grid.x*4+simd, group=grid.y;
    s+=grid.z*stride;
    uint op=args.x+group, bytes=op==5?1728:640;
    uint dest=group==0?Q:PAIR+(group-1)*D;
    uint meta=group==0?SCALE:PAIR+2*D+group*2;
    device const uchar *w=group==0?primary:group==1?input:gate;
    device const half4 *activations=(device const half4*)(s+dest);
    device const uchar *start=w+16+(2*row)*bytes;
    float2 total=op==5?packedRows<1728>(start,start+1728,activations,lane):
                       packedRows<640>(start,start+640,activations,lane);
    float2 result=simd_sum(total)-s[meta+1];
    if(lane==0){
        float scale=float(as_type<half>(ushort(w[0]|(ushort(w[1])<<8))));
        result*=scale*s[meta];
        uint j=2*row;
        if(op==5){s[j]+=result.x;s[j+1]+=result.y;}
        else{
            j+=op<3?F+op*D:op==3?OUT:PAIR;
            s[j]=result.x;s[j+1]=result.y;
        }
    }
}
