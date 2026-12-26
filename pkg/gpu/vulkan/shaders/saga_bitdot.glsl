#extension GL_KHR_shader_subgroup_basic : require
#extension GL_KHR_shader_subgroup_arithmetic : require
#extension GL_EXT_control_flow_attributes : require

// Each signed activation bit plane contributes the population of positive
// matches minus negative matches. XOR counts the latter's complement, so
// add the negative mask population once (signed bit coefficients sum to -1).
ivec2 sagaPlaneDot(uvec2 first,uvec2 second,uint a[8]){
    ivec2 sum=ivec2(bitCount(first.y),bitCount(second.y));
    [[unroll]] for(uint b=0;b<8;b++){
        uint bits=a[b];
        ivec2 hits=ivec2(bitCount((first.x&bits)^first.y),bitCount((second.x&bits)^second.y));
        sum+=hits*(b==7?-128:1<<b);
    }
    return sum;
}
