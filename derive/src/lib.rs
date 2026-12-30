#![deny(missing_docs)]
//! Schema derivation for shared-memory messages in `shm-pi-channel`.

use proc_macro::TokenStream;
use quote::quote;
use syn::{Data, DeriveInput, Fields, parse_macro_input};

/// Derive `ShmData` for a non-generic `Pod` struct with named `ShmData` fields.
#[proc_macro_derive(ShmData)]
pub fn derive(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;
    let err = |msg| {
        syn::Error::new_spanned(name, msg)
            .into_compile_error()
            .into()
    };
    if !input.generics.params.is_empty() {
        return err("ShmData requires a concrete non-generic struct");
    }
    let Data::Struct(ref data) = input.data else {
        return err("ShmData requires a struct");
    };
    let Fields::Named(ref fields) = data.fields else {
        return err("ShmData requires named fields");
    };
    let mix = fields.named.iter().map(|f|{
        let id=f.ident.as_ref().unwrap();
        let ty=&f.ty;
        quote!{
            hash = ::shm_pi_channel::__mix(hash,stringify!(#id).as_bytes());
            hash = ::shm_pi_channel::__mix(hash,&(::core::mem::offset_of!(Self,#id) as u64).to_le_bytes());
            hash = ::shm_pi_channel::__mix(hash,&<#ty as ::shm_pi_channel::ShmData>::SCHEMA_ID.to_le_bytes());
        }
    });
    quote!{
        impl ::shm_pi_channel::ShmData for #name {
            const SCHEMA_ID:u64={
                let mut hash=::shm_pi_channel::__mix(0xcbf29ce484222325,concat!("shm-v1:",module_path!(),"::",stringify!(#name)).as_bytes());
                hash=::shm_pi_channel::__mix(hash,&(::core::mem::size_of::<Self>() as u64).to_le_bytes());
                hash=::shm_pi_channel::__mix(hash,&(::core::mem::align_of::<Self>() as u64).to_le_bytes());
                #(#mix)*
                hash | (1u64<<63)
            };
        }
    }.into()
}
