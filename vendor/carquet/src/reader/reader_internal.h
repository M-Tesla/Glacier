/**
 * @file reader_internal.h
 * @brief Internal reader structures
 *
 * This header defines internal structures that are shared between
 * reader components but not exposed in the public API.
 */

#ifndef CARQUET_READER_INTERNAL_H
#define CARQUET_READER_INTERNAL_H

#include <carquet/carquet.h>
#include "thrift/parquet_types.h"
#include "core/arena.h"
#include <stdio.h>

#ifdef _WIN32
#include <windows.h>
#endif

#ifdef __cplusplus
extern "C" {
#endif

/* ============================================================================
 * Memory Mapping Types
 * ============================================================================
 */

/**
 * Indicates whether data is owned (malloc'd) or a view (mmap pointer).
 */
typedef enum carquet_data_ownership {
    CARQUET_DATA_OWNED = 0,    /* Data is malloc'd, caller must free */
    CARQUET_DATA_VIEW = 1,     /* Data is view into mmap, do NOT free */
} carquet_data_ownership_t;

/**
 * Platform-specific memory mapping handle.
 */
typedef struct carquet_mmap_info {
    uint8_t* data;
    size_t size;
#ifdef _WIN32
    HANDLE file_handle;
    HANDLE mapping_handle;
#else
    int fd;
#endif
    bool is_valid;
} carquet_mmap_info_t;

/* ============================================================================
 * Internal Schema Structure
 * ============================================================================
 */

struct carquet_schema {
    carquet_arena_t arena;
    parquet_schema_element_t* elements;
    int32_t* parent_indices;    /* Parent element index for each element (-1 for root) */
    int32_t num_elements;
    int32_t capacity;           /* Capacity of elements/leaf arrays */

    /* Computed fields */
    int32_t* leaf_indices;      /* Map leaf index -> schema element index */
    int32_t num_leaves;         /* Number of leaf columns */
    int16_t* max_def_levels;    /* Max definition level per leaf */
    int16_t* max_rep_levels;    /* Max repetition level per leaf */
};

/* ============================================================================
 * Internal Reader Structure
 * ============================================================================
 */

/**
 * Pre-buffered I/O cache for coalesced reads.
 */
typedef struct carquet_prebuffer {
    uint8_t* data;          /* Coalesced read buffer */
    int64_t file_offset;    /* Start offset in file */
    size_t size;            /* Size of buffer */
    int32_t row_group;      /* Row group this cache is for (-1 = none) */
} carquet_prebuffer_t;

struct carquet_reader {
    FILE* file;
    bool owns_file;

    /* Memory-mapped data */
    const uint8_t* mmap_data;
    size_t file_size;
    carquet_mmap_info_t* mmap_info;  /* Platform-specific mmap handle, NULL if not using mmap */

    /* Metadata */
    carquet_arena_t arena;
    parquet_file_metadata_t metadata;
    carquet_schema_t* schema;

    /* Options */
    carquet_reader_options_t options;

    /* Pre-buffered I/O cache */
    carquet_prebuffer_t prebuffer;

    /* State */
    bool is_open;
};

/* ============================================================================
 * Internal Column Reader Structure
 * ============================================================================
 */

/**
 * Node in the BYTE_ARRAY page retention list.
 * Flexible array member holds the actual page bytes.
 */
typedef struct carquet_retained_page {
    struct carquet_retained_page* next;
    size_t size;
    uint8_t data[];
} carquet_retained_page_t;

struct carquet_column_reader {
    carquet_reader_t* file_reader;
    int32_t row_group_index;
    int32_t column_index;

    /* Column metadata */
    const parquet_column_chunk_t* chunk;
    const parquet_column_metadata_t* col_meta;

    /* Schema info */
    int16_t max_def_level;
    int16_t max_rep_level;
    carquet_physical_type_t type;
    int32_t type_length;

    /* Reading state */
    int64_t values_remaining;
    int64_t data_start_offset;    /* Actual offset of first data page in file */
    int64_t current_page;

    /* Page data */
    uint8_t* page_buffer;
    size_t page_buffer_size;
    size_t page_buffer_capacity;

    /* Dictionary */
    bool has_dictionary;
    uint8_t* dictionary_data;
    size_t dictionary_size;
    int32_t dictionary_count;
    uint32_t* dictionary_offsets;  /* Offset cache for O(1) BYTE_ARRAY lookup */
    carquet_data_ownership_t dictionary_ownership; /* OWNED or VIEW */

    /* Retained page data for BYTE_ARRAY value pointers.
     * When a BYTE_ARRAY PLAIN page is decoded, the resulting
     * carquet_byte_array_t.data pointers reference bytes inside the
     * (decompressed or file) page buffer. A single batch read may span
     * multiple pages, so we must keep EVERY page buffer alive until the
     * batch is consumed. We accumulate them in a singly linked list that
     * is flushed on row-group reset and column-reader free. */
    struct carquet_retained_page* retained_pages;

    /* Current page state for partial reads */
    bool page_loaded;           /* Is a page currently loaded? */
    int32_t page_num_values;    /* Total values in current page */
    int32_t page_values_read;   /* Values already read from current page */
    int32_t page_header_size;   /* Size of current page header */
    int32_t page_compressed_size; /* Size of current page compressed data */
    uint8_t* decoded_values;    /* Buffer for decoded values from current page */
    int16_t* decoded_def_levels; /* Buffer for decoded definition levels */
    int16_t* decoded_rep_levels; /* Buffer for decoded repetition levels */
    size_t decoded_capacity;    /* Capacity of decoded buffers, in values */
    size_t decoded_value_size;  /* Per-value byte width the values buffer was
                                 * allocated with; realloc when it changes (e.g.
                                 * preserve_dictionary flips index/value width) */
    carquet_data_ownership_t decoded_ownership; /* OWNED or VIEW (mmap) */

    /* Reusable buffers to reduce allocations */
    uint32_t* indices_buffer;   /* Reusable buffer for dictionary indices */
    size_t indices_capacity;    /* Capacity of indices buffer */
    uint8_t* decompress_buffer; /* Reusable decompression buffer */
    size_t decompress_capacity; /* Capacity of decompression buffer */

    /* Dictionary preservation mode */
    bool preserve_dictionary;   /* If true, skip materialization, keep indices */
    /* Sum path: histogram indices while decoding instead of writing them. */
    bool sum_dictionary;
    bool sum_active;
    /* Chunk statistics say every value is present. Levels stay in the page
     * only so the value bytes can be skipped; they are not decoded. */
    bool all_present;
    /* Index histogram. Grown to the dictionary size, up to 1<<20 entries. */
    uint32_t* sum_counts;
    int32_t sum_cap;
    /* PLAIN byte-array pages in a dictionary chunk. Length-prefixed, copied
     * out of the decompressed page because that buffer is reused. */
    uint8_t* plain_blob;
    size_t plain_blob_len;
    size_t plain_blob_cap;
    int64_t plain_rows;
    /* When set, a PLAIN page is counted in place and not copied. */
    void (*plain_page_fn)(const uint8_t *data, size_t size, int32_t nvalues, void *ctx);
    void *plain_page_ctx;
    /* Grouped sum: while the value dictionary indices are unpacked, add the
     * dictionary value into sums[key_index]. The full index vector is not stored. */
    struct carquet_pair_sum *pair;
};

/* Key indices are already decoded. Value indices are consumed as they are unpacked. */
typedef struct carquet_pair_sum {
    const uint32_t *keys;
    int64_t key_n;
    int64_t row;
    double *sums;
    uint64_t *counts;
    uint32_t nslots;
    int active;
    int failed;
} carquet_pair_sum_t;

static inline void carquet_column_note_all_present(carquet_column_reader_t* col) {
    if (!col) return;
    col->all_present = false;
    if (!col->col_meta || col->max_rep_level != 0) return;
    if (!col->col_meta->has_statistics) return;
    if (col->col_meta->statistics.has_null_count &&
        col->col_meta->statistics.null_count == 0) {
        col->all_present = true;
    }
}

/* ============================================================================
 * Internal Functions
 * ============================================================================
 */

/**
 * Build schema structure from parsed metadata.
 */
carquet_schema_t* build_schema(
    carquet_arena_t* arena,
    const parquet_file_metadata_t* metadata,
    carquet_error_t* error);

/**
 * Validate a row group index against a reader's loaded metadata.
 */
bool carquet_reader_row_group_index_valid(
    const carquet_reader_t* reader,
    int32_t row_group_index);

/**
 * Open file with memory mapping.
 * Returns mmap_info on success, NULL on failure (fallback to fread).
 */
carquet_mmap_info_t* carquet_mmap_open(const char* path, carquet_error_t* error);

/**
 * Close memory mapping and release resources.
 */
void carquet_mmap_close(carquet_mmap_info_t* mmap_info);

/**
 * Check if a page is eligible for zero-copy reading.
 * Requires: uncompressed, PLAIN encoding, fixed-size type.
 */
bool carquet_page_is_zero_copy_eligible(
    carquet_compression_t codec,
    carquet_encoding_t encoding,
    carquet_physical_type_t type);

/**
 * Ensure the current page is loaded and ready for reading.
 * Advances to the next page when the current one has been fully consumed.
 */
carquet_status_t carquet_column_ensure_page_loaded(
    carquet_column_reader_t* reader,
    carquet_error_t* error);

/**
 * Retain a copy of a page data buffer on the column reader's retention list.
 * Returns the pointer to the retained bytes (stable until the retention list
 * is flushed) on success, or NULL on out-of-memory.
 * BYTE_ARRAY PLAIN decoding uses this so that carquet_byte_array_t.data
 * pointers remain valid across page boundaries within a batch.
 */
uint8_t* carquet_column_retain_page(
    carquet_column_reader_t* reader,
    const uint8_t* src,
    size_t size);

/**
 * Free and clear the retained page list on the column reader.
 */
void carquet_column_clear_retained_pages(carquet_column_reader_t* reader);

/**
 * Ensure the column's dictionary page (if any) is loaded. Idempotent.
 * After this returns CARQUET_OK, reader->data_start_offset points to the
 * first data page even when the writer recorded a stale data_page_offset.
 */
carquet_status_t carquet_column_ensure_dictionary_loaded(
    carquet_column_reader_t* reader,
    carquet_error_t* error);

/**
 * Seek the column reader to a specific data page so that the next page
 * load decodes that page. Dictionary state is preserved. The value count
 * for skipped pages is recovered by walking page headers between the
 * current position and the target, so the caller does not need to know
 * it; the `values_before_page` parameter is informational only.
 *
 * @param reader              Column reader
 * @param page_file_offset    Absolute file offset of the target data page
 * @param values_before_page  Reserved; currently unused (pass 0).
 */
carquet_status_t carquet_column_reader_seek_to_data_page(
    carquet_column_reader_t* reader,
    int64_t page_file_offset,
    int64_t values_before_page,
    carquet_error_t* error);

/**
 * Build an offset index by walking data-page headers. Used when the file
 * was written without a page index, so a row-range read can seek to a page
 * instead of decompressing every preceding page. Flat columns only.
 * Caller frees with carquet_offset_index_free().
 */
carquet_offset_index_t* carquet_column_synthesize_offset_index(
    carquet_column_reader_t* reader,
    carquet_error_t* error);

carquet_offset_index_t* carquet_offset_index_from_locations(
    const carquet_page_location_t* locs, int32_t count);

/* ============================================================================
 * Page Decompression (shared between page_reader and batch_reader)
 * ============================================================================
 */

carquet_status_t carquet_decompress_page(
    carquet_compression_t codec,
    const uint8_t* compressed,
    size_t compressed_size,
    uint8_t* decompressed,
    size_t decompressed_capacity,
    size_t* decompressed_size);

#ifdef __cplusplus
}
#endif

#endif /* CARQUET_READER_INTERNAL_H */
