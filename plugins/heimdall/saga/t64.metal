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
constant uint filmRank=16, filmCond=3*D+filmRank, filmWeights=2*D*filmRank;
constant uint Z=33540, Low=Z+D, stride=36120;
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

// RMS normalization and the affine input modulation produce one vector
// shared by all of a sublayer's T64 projections.
kernel void saga_film(device float *s [[buffer(0)]],
                      device const float *n [[buffer(2)]],
                      constant uint4 &args [[buffer(3)]],
                      device const float *film [[buffer(7)]],
                      device const float *condition [[buffer(8)]],
                      uint token [[threadgroup_position_in_grid]],
                      uint tid [[thread_index_in_threadgroup]]) {
    threadgroup float temp[8];
    threadgroup float input[2560];
    s+=token*stride;
    bool mlp=args.x==4;
    float sum=0;
    for(uint j=tid;j<D;j+=256){
        if(mlp)s[j]+=s[OUT+j]*condition[2*D+j];
        sum+=s[j]*s[j];
    }
    float rms=sqrt(reduce256(sum,tid,temp,false)/float(D)+1e-6f);
    n+=mlp?6*D:0;
    condition+=mlp?filmCond:0;
    for(uint j=tid;j<D;j+=256){
        float z=s[j]*n[j]/rms;
        z=z*condition[j]+condition[D+j];
        input[j]=z;
        s[Z+j]=z;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    uint row=tid/32, lane=tid%32;
    film+=(mlp?filmWeights:0)+row*D;
    float2 dotSum=0;
    for(uint j=lane;j<D;j+=32){
        float a=input[j];
        dotSum.x+=film[j]*a;
        dotSum.y+=film[8*D+j]*a;
    }
    float2 value=simd_sum(dotSum);
    if(lane==0){
        s[Low+row]=value.x*condition[3*D+row];
        s[Low+row+8]=value.y*condition[3*D+row+8];
    }
}

kernel void saga_quant(device float *s [[buffer(0)]],
                       device float *state [[buffer(1)]],
                       device const float *n [[buffer(2)]],
                       constant uint4 &args [[buffer(3)]],
                       device const float *film [[buffer(7)]],
                       uint2 grid [[threadgroup_position_in_grid]],
                       uint tid [[thread_index_in_threadgroup]]) {
    threadgroup float temp[8];
    uint group=grid.x;
    s+=grid.y*stride;
    // Stage 6 consumes the states produced by saga_channels for a prompt.
    bool conditioned=stage>=7;
    uint op=stage==0 || stage==7 || stage==9?group:stage==6?3:stage==8 || stage==10?4:stage;
    // Before the MLP, its unused scratch holds two extra quantized vectors.
    uint dest=group==0?Q:PAIR+(group-1)*D;
    uint meta=group==0?SCALE:PAIR+2*D+group*2;
    uint count=stage==5?6912:D;
    uint base=(op<3?op+1:op==3?5:op==4?7:9)*D;
    float v[27];
    float sum=0;
    for(uint j=tid,k=0;j<count;j+=256,k++){
        float a;
        if(stage>=9) {
            a=s[Z+j];
        } else if(conditioned) {
            device const float *up=film+(op==4?filmWeights:0)+(D+j)*filmRank;
            float delta=0;
            for(uint k=0;k<filmRank;k++)delta+=up[k]*s[Low+k];
            a=s[Z+j]+delta;
        } else if (op==5) {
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
    if(op!=5 && !conditioned){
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
    // A SIMD group writes the eight bit planes of 32 signed activations.
    uint lane=tid&31;
    device uint *packed=(device uint*)(s+dest);
    for(uint j=tid,k=0;j<count;j+=256,k++){
        uint a=uint(int(rint(v[k]*factor)));
        #pragma clang loop unroll(full)
        for(uint b=0;b<8;b++){
            uint bits=uint((ulong)simd_ballot(((a>>b)&1u)!=0));
            if(lane==0)packed[j/4+b]=bits;
        }
    }
}

// For one activation bit plane, toggling the negative lanes counts
// positive-minus-negative matches plus the number of negative weights.
// The coefficients of a signed byte sum to -1, so add that count once.
inline int2 planeDot(uint2 first,uint2 second,device const uint *a) {
    int2 sum=int2(popcount(first.y),popcount(second.y));
    #pragma clang loop unroll(full)
    for(uint b=0;b<8;b++){
        uint bits=a[b];
        int2 counts=int2(popcount((first.x&bits)^first.y),popcount((second.x&bits)^second.y));
        sum+=counts*(b==7?-128:1<<b);
    }
    return sum;
}

template<uint blocks>
inline int2 packedRows(device const uint2 *first,device const uint2 *second,
                       device const uint *a,uint lane,uint size=blocks){
    int2 total=0;
    for(uint j=lane;j<size;j+=32){
        total+=planeDot(first[j],second[j],a+8*j);
    }
    return total;
}

kernel void saga_logits_kernel(device const uchar *w [[buffer(0)]],
                               device const uint *x [[buffer(1)]],
                               device float *y [[buffer(2)]],
                               device const char *delta [[buffer(3)]],
                               device const int *lookup [[buffer(4)]],
                               uint2 group [[threadgroup_position_in_grid]],
                               uint simd [[simdgroup_index_in_threadgroup]],
                               uint lane [[thread_index_in_simdgroup]]) {
    uint row=2*(4*group.x+simd);
    x+=group.y*(D/4+D+2);
    device const float *centered=(device const float*)(x+D/4);
    device const uint2 *codes=(device const uint2*)(w+16)+row*(D/32);
    int2 acc=packedRows<D/32>(codes,codes+D/32,x,lane);
    float scale=float(as_type<half>(ushort(w[0]|(ushort(w[1])<<8))));
    float2 score=float2(simd_sum(acc))*scale*centered[D];
    int2 idx=int2(lookup[row],lookup[row+1])-1;
    float2 shift=float2(dialogueShift(delta,centered,idx.x,lane),dialogueShift(delta,centered,idx.y,lane));
    if(lane==0){
        y[group.y*32000+row]=idx.x<0?score.x:score.x+shift.x*centered[D+1];
        y[group.y*32000+row+1]=idx.y<0?score.y:score.y+shift.y*centered[D+1];
    }
}

struct SagaMatvec {
    uint blocks, count, sharedInput, rows[3];
};

kernel void saga_t64(device const uchar *primary [[buffer(0)]],
                     device const uint *x [[buffer(1)]],
                     device float *y [[buffer(2)]],
                     constant SagaMatvec &dims [[buffer(3)]],
                     device const uchar *secondary [[buffer(5)]],
                     device const uchar *tertiary [[buffer(6)]],
                     uint3 group [[threadgroup_position_in_grid]],
                     uint simd [[simdgroup_index_in_threadgroup]],
                     uint lane [[thread_index_in_simdgroup]]) {
    uint blocks=dims.blocks, count=dims.count, rows=dims.rows[group.z];
    uint row=2*(4*group.x+simd);
    if(row>=rows) return;
    uint input=(dims.sharedInput?0:group.z*count)+group.y;
    device const uint *a=x+input*blocks*8;
    device const uchar *w=group.z==0?primary:group.z==1?secondary:tertiary;
    device const uint2 *first=(device const uint2*)(w+16)+row*blocks;
    device const uint2 *second=first+(row+1<rows?blocks:0);
    int2 total;
    if(blocks==80) total=packedRows<80>(first,second,a,lane);
    else if(blocks==216) total=packedRows<216>(first,second,a,lane);
    else total=packedRows<0>(first,second,a,lane,blocks);
    float2 result=float2(simd_sum(total));
    if(lane==0){
        float scale=float(as_type<half>(ushort(w[0]|(ushort(w[1])<<8))));
        uint previousRows=(group.z>0?dims.rows[0]:0)+(group.z>1?dims.rows[1]:0);
        uint out=previousRows*count+group.y*rows+row;
        y[out]=result.x*scale;
        if(row+1<rows) y[out+1]=result.y*scale;
    }
}

template<uint blocks>
inline int4 pairedRows(device const uint2 *start,device const uint *a,uint lane){
    int4 total=0;
    for(uint j=lane;j<blocks;j+=32){
        uint2 first=start[j],second=start[j+blocks];
        total+=int4(planeDot(first,second,a+8*j),planeDot(first,second,a+stride+8*j));
    }
    return total;
}

kernel void saga_pair(device float *s [[buffer(0)]],
                      constant uint4 &args [[buffer(3)]],
                      device const uchar *primary [[buffer(4)]],
                      device const uchar *input [[buffer(5)]],
                      device const uchar *gate [[buffer(6)]],
                      device const float *condition [[buffer(8)]],
                      uint3 grid [[threadgroup_position_in_grid]],
                      uint simd [[simdgroup_index_in_threadgroup]],
                      uint lane [[thread_index_in_simdgroup]]) {
    uint row=grid.x*4+simd, group=grid.y;
    s+=grid.z*2*stride;
    uint op=args.x+group, blocks=op==5?216:80;
    uint dest=group==0?Q:PAIR+(group-1)*D;
    uint meta=group==0?SCALE:PAIR+2*D+group*2;
    device const uchar *w=group==0?primary:group==1?input:gate;
    device const uint *a=(device const uint*)(s+dest);
    device const uint2 *start=(device const uint2*)(w+16)+(2*row)*blocks;
    int4 total=op==5?pairedRows<216>(start,a,lane):pairedRows<80>(start,a,lane);
    float4 sums=float4(simd_sum(total));
    if(lane==0){
        float scale=float(as_type<half>(ushort(w[0]|(ushort(w[1])<<8))));
        for(uint t=0;t<2;t++){
            device float *p=s+t*stride;
            float2 result=t==0?sums.xy:sums.zw;
            result*=scale*p[meta];
            uint j=2*row;
            if(op==5){
                if(args.z)result*=float2(condition[filmCond+2*D+j],condition[filmCond+2*D+j+1]);
                p[j]+=result.x;p[j+1]+=result.y;
            }
            else{
                j+=op<3?F+op*D:op==3?OUT:PAIR;
                p[j]=result.x;p[j+1]=result.y;
            }
        }
    }
}

kernel void saga_project(device float *s [[buffer(0)]],
                         constant uint4 &args [[buffer(3)]],
                         device const uchar *primary [[buffer(4)]],
                         device const uchar *input [[buffer(5)]],
                         device const uchar *gate [[buffer(6)]],
                         device const float *condition [[buffer(8)]],
                         uint3 grid [[threadgroup_position_in_grid]],
                         uint simd [[simdgroup_index_in_threadgroup]],
                         uint lane [[thread_index_in_simdgroup]]) {
    uint row=grid.x*4+simd, group=grid.y;
    s+=grid.z*stride;
    uint op=args.x+group, blocks=op==5?216:80;
    uint dest=group==0?Q:PAIR+(group-1)*D;
    uint meta=group==0?SCALE:PAIR+2*D+group*2;
    device const uchar *w=group==0?primary:group==1?input:gate;
    device const uint *activations=(device const uint*)(s+dest);
    device const uint2 *start=(device const uint2*)(w+16)+(2*row)*blocks;
    int2 total=op==5?packedRows<216>(start,start+216,activations,lane):
                     packedRows<80>(start,start+80,activations,lane);
    float2 result=float2(simd_sum(total));
    if(lane==0){
        float scale=float(as_type<half>(ushort(w[0]|(ushort(w[1])<<8))));
        result*=scale*s[meta];
        uint j=2*row;
        if(op==5){
            if(args.z)result*=float2(condition[filmCond+2*D+j],condition[filmCond+2*D+j+1]);
            s[j]+=result.x;s[j+1]+=result.y;
        }
        else{
            j+=op<3?F+op*D:op==3?OUT:PAIR;
            s[j]=result.x;s[j+1]=result.y;
        }
    }
}
