#include <lean/lean.h>

void lean_initialize_runtime_module(void);
void lean_initialize_thread(void);
void lean_finalize_thread(void);
lean_object *initialize_Arithmetic(uint8_t builtin, lean_obj_arg world);
lean_object *saga_lean_arithmetic(lean_obj_arg input);

static bool initialized;
static bool ready;

static void initialize(void) {
    lean_initialize_runtime_module();
    lean_object *result = initialize_Arithmetic(1, lean_io_mk_world());
    ready = lean_io_result_is_ok(result);
    lean_dec(result);
    if (ready) lean_io_mark_end_initialization();
}

// Negative values indicate a bridge failure; Lean reports formula errors as text.
__attribute__((visibility("default")))
int saga_arithmetic_v1(const char *input, size_t length, char *output, size_t capacity) {
    // The host serializes access to the embedded runtime.
    if (!initialized) {
        initialize();
        initialized = true;
    }
    if (!ready) return -1;
    lean_initialize_thread();
    lean_object *result = saga_lean_arithmetic(lean_mk_string_from_bytes(input, length));
    size_t size = lean_string_size(result) - 1;
    int written = -1;
    if (size < capacity) {
        const char *text = lean_string_cstr(result);
        for (size_t i = 0; i < size; i++) output[i] = text[i];
        written = (int)size;
    }
    lean_dec(result);
    lean_finalize_thread();
    return written;
}
