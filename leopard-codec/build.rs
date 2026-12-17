//! Build script generating lookup tables.

use std::{array, env, fs::File, path::Path};

// Number of bits per element
const BITS: usize = 8;
// Finite field order: Number of elements in the field
const ORDER: usize = 256;
// Modulus for field operations
const MODULUS: u8 = 255;
// LFSR Polynomial that generates the field elements
const POLYNOMIAL: usize = 0x11D;
// Basis used for generating logarithm tables
const CANTOR_BASIS: [u8; BITS] = [1, 214, 152, 146, 86, 200, 88, 230];

macro_rules! write_table {
    ($dest:expr, $table:ident) => {{
        let typ = type_name_of_val(&$table);
        let name = stringify!($table).to_ascii_uppercase();
        let table = format!("pub static {name}: {typ} = {:?};\n", $table);
        ::std::io::Write::write_all($dest, table.as_bytes()).expect(&format!(
            "Failed to write lookup table: {}",
            stringify!($table)
        ));
    }};
}

fn main() {
    let out_dir = env::var("OUT_DIR").unwrap();
    let dest_path = Path::new(&out_dir).join("table.rs");
    let mut outfile = File::create(dest_path).expect("Failed to create file for lookup tables");

    let (log, exp) = create_log_tables();
    write_table!(&mut outfile, log);
    write_table!(&mut outfile, exp);

    let muls = create_mul_table(&log, &exp);
    write_table!(&mut outfile, muls);
}

/// For each `log_m`, the products of exp(log_m) with the basis elements `1 << bit`, as
/// `prepare` in the library computes them (with the partial reduction of `add_mod`).
fn create_mul_table(log: &[u8; ORDER], exp: &[u8; ORDER]) -> [[u8; BITS]; ORDER] {
    array::from_fn(|log_m| {
        array::from_fn(|bit| {
            let a = 1usize << bit;
            let sum = log[a] as u32 + log_m as u32;
            let reduced = (sum + (sum >> BITS)) as u8;
            exp[reduced as usize]
        })
    })
}

fn create_log_tables() -> ([u8; ORDER], [u8; ORDER]) {
    let mut log_table = [0u8; ORDER];
    let mut exp_table = [0u8; ORDER];
    let mut state: usize = 1;

    // generate field group with LFSR
    for i in 0..MODULUS {
        exp_table[state] = i;
        state <<= 1;
        if state >= ORDER {
            state ^= POLYNOMIAL;
        }
    }
    exp_table[0] = MODULUS;

    // convert to Cantor basis
    log_table[0] = 0;
    for (i, basis) in CANTOR_BASIS.iter().enumerate() {
        let width = 1 << i;
        for j in 0..width {
            log_table[j + width] = log_table[j] ^ basis;
        }
    }
    log_table = array::from_fn(|i| exp_table[log_table[i] as usize]);

    // generate exponent table from logarithm table
    for i in 0..ORDER {
        exp_table[log_table[i] as usize] = i.try_into().expect("must be valid u8");
    }

    // note: handles modulus wrap around with LUT
    exp_table[MODULUS as usize] = exp_table[0];

    (log_table, exp_table)
}

fn type_name_of_val<T: ?Sized>(_val: &T) -> &'static str {
    std::any::type_name::<T>()
}
