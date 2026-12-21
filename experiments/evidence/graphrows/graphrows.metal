#include <metal_stdlib>
using namespace metal;

// One SIMD group normalizes one token. Optional residual add precedes RMS.
kernel void rms(device float *x, device const float *w, device float *y,
                device const float *res, constant uint &add,
                uint t [[threadgroup_position_in_grid]], uint k [[thread_index_in_threadgroup]]) {
    x+=t*1024; y+=t*1024;
    float sum=0;
    for(uint j=k;j<1024;j+=32){
        float v=x[j]; if(add){v+=res[t*1024+j];x[j]=v;} sum+=v*v;
    }
    float scale=rsqrt(simd_sum(sum)/1024.f+1e-6f);
    for(uint j=k;j<1024;j+=32)y[j]=x[j]*scale*w[j];
}

kernel void quant(device const float *x, device const float *w, device char *q,
                  device float *scales, constant uint &n,
                  uint t [[threadgroup_position_in_grid]], uint k [[thread_index_in_threadgroup]]) {
    x+=t*n; q+=t*n;
    float sum=0;
    for(uint j=k;j<n;j+=32) sum+=x[j]*x[j];
    float inv=rsqrt(simd_sum(sum)/float(n)+1e-6f);
    float peak=1e-5f;
    for(uint j=k;j<n;j+=32)peak=max(peak,abs(x[j]*inv*w[j]));
    float scale=simd_max(peak)/127.f;
    if(k==0)scales[t]=scale;
    for(uint j=k;j<n;j+=32)q[j]=char(rint(x[j]*inv*w[j]/scale));
}

// Packed low and high nibbles denote additions and subtractions.
kernel void ternary(device const char4 *q, device const uchar *weights,
                    device float *y, device const float *scales, device const float *factor,
                    constant uint2 &shape, uint2 r [[threadgroup_position_in_grid]],
                    uint k [[thread_index_in_threadgroup]]) {
    int sum=0;
    for(uint j=k;j<shape.x;j+=32){
        uchar v=weights[r.x*shape.x+j];
        int4 a=int4(q[r.y*shape.x+j]);
        const uchar4 mask=uchar4(1,2,4,8);
        int4 b=select(int4(0),a,(uchar4(v)&mask)!=uchar4(0))
             - select(int4(0),a,(uchar4(v>>4)&mask)!=uchar4(0));
        sum+=b.x+b.y+b.z+b.w;
    }
    int total=simd_sum(sum);
    if(k==0)y[r.y*shape.y+r.x]=float(total)*scales[r.y]*factor[0];
}
inline float sig(float x){return 1.f/(1.f+exp(-x));}
kernel void recur(device const float *i,device const float *f,device float *g,
                  device const float *lower,device float *state,constant uint2 &args,
                  uint k [[thread_position_in_grid]]){
    float h=state[k];
    for(uint j=k;j<args.x*1024;j+=1024){
        float keep=sig(f[j]);
        if(args.y)keep=lower[k]+(1.f-lower[k])*keep;
        h=h*keep+i[j]*sig(i[j])*(1.f-keep);
        g[j]*=h*sig(h);
    }
    state[k]=h;
}
kernel void swiglu(device const float *up,device float *out,uint j [[thread_position_in_grid]]){
    uint a=j+(j/2816)*2816;
    out[j]=up[a]*sig(up[a])*up[a+2816];
}
kernel void plusResidual(device float *x,device const float *z,uint j [[thread_position_in_grid]]){
    x[j]+=z[j];
}
