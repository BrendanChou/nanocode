use crate::libc;
use std::{
    ffi::CStr,
    process::ExitCode,
    sync::atomic::{AtomicPtr, AtomicUsize, Ordering},
};

static COUNT: AtomicUsize = AtomicUsize::new(0);
static ARGUMENTS: AtomicPtr<*const libc::c_char> = AtomicPtr::new(std::ptr::null_mut());

pub const VERSION_ARGUMENTS: &[&CStr] = &[c"--version", c"-V"];

pub fn only_argument_in(candidates: &[&CStr]) -> bool {
    let arguments = ARGUMENTS.load(Ordering::Acquire);
    COUNT.load(Ordering::Acquire) == 2
        && candidates.contains(&unsafe { CStr::from_ptr(*arguments.add(1)) })
}

pub fn print(mut bytes: &[u8]) -> std::io::Result<()> {
    while !bytes.is_empty() {
        let written =
            unsafe { libc::write(libc::STDOUT_FILENO, bytes.as_ptr().cast(), bytes.len()) };
        if written < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::Interrupted {
                return Err(error);
            }
            continue;
        }
        bytes = &bytes[usize::try_from(written).expect("a successful write returns a count")..];
    }
    Ok(())
}

pub fn prepare(count: libc::c_int, arguments: *const *const libc::c_char) {
    ARGUMENTS.store(arguments.cast_mut(), Ordering::Release);
    COUNT.store(
        usize::try_from(count).expect("argc is not negative"),
        Ordering::Release,
    );
    for fd in 0..=2 {
        if unsafe { libc::fcntl(fd, libc::F_GETFD) } == -1
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::EBADF)
            && unsafe { libc::open(c"/dev/null".as_ptr(), libc::O_RDWR) } == -1
        {
            unsafe { libc::abort() }
        }
    }
    unsafe { libc::signal(libc::SIGPIPE, libc::SIG_IGN) };
    unsafe { libc::mallopt(libc::M_ARENA_MAX, 1) };
}

pub fn first_argument_is(candidate: &CStr) -> bool {
    let arguments = ARGUMENTS.load(Ordering::Acquire);
    COUNT.load(Ordering::Acquire) >= 2 && unsafe { CStr::from_ptr(*arguments.add(1)) } == candidate
}

pub fn split_read_only_segments() {
    if !only_argument_in(VERSION_ARGUMENTS) {
        unsafe { libc::dl_iterate_phdr(Some(split_object), std::ptr::null_mut()) };
    }
}

pub fn split_read_only_segments_in_background() {
    if std::thread::Builder::new()
        .name("nanocode-split".to_owned())
        .spawn(split_read_only_segments)
        .is_err()
    {
        split_read_only_segments();
    }
}

const SPLIT_PAGES: usize = 3;

/// Splits the read-only segments of the object holding nanocode's hot text (.text.hot, which build.rs lays out from
/// text.order) into SPLIT_PAGES-page runs everywhere but that hot text, and drops the object's relocation table. A
/// read fault maps up to 64 KiB of the page cache around it, clamped to its mapping: the hot text, which a session
/// runs nearly all of, keeps whole windows and so takes fewer faults, while a fault in the cold text or the read-only
/// data maps at most SPLIT_PAGES pages instead of the window around one function or constant. The runs alternate
/// MADV_DONTDUMP, which only splits the mapping (core dumps leave file-backed text out anyway); unlike the
/// MADV_RANDOM of split_read_only_segments it keeps readahead, so a binary not yet in the page cache still reads in
/// large chunks. Runs before main in every dist or lite binary that links this crate on x86_64 Linux (cfg
/// nanocode_text_order), so hosts that embed nanocode get it as the CLI does.
#[cfg(nanocode_text_order)]
pub fn split_cold_segments() {
    unsafe extern "C" {
        static __nanocode_text_hot_start: u8;
        static __nanocode_text_hot_end: u8;
    }
    let mut hot = [
        (&raw const __nanocode_text_hot_start).addr(),
        (&raw const __nanocode_text_hot_end).addr(),
    ];
    unsafe { libc::dl_iterate_phdr(Some(split_cold_object), (&raw mut hot).cast()) };
}

#[cfg(nanocode_text_order)]
#[used]
#[unsafe(link_section = ".init_array")]
static SPLIT_COLD_SEGMENTS: extern "C" fn() = {
    extern "C" fn split() {
        split_cold_segments();
    }
    split
};

/// Drops the pages of an object's relocation table (.rela.dyn): the dynamic linker read all of it to relocate the
/// object before any constructor ran and nothing reads it again, but its file pages stay mapped.
#[cfg(nanocode_text_order)]
unsafe fn release_relocations(object: &libc::dl_phdr_info, headers: &[libc::Elf64_Phdr]) {
    let base = object.dlpi_addr as usize;
    let Some(dynamic) = headers
        .iter()
        .find(|header| header.p_type == libc::PT_DYNAMIC)
    else {
        return;
    };
    let (mut table, mut bytes) = (0, 0);
    let mut entry = (base + dynamic.p_vaddr as usize) as *const libc::Elf64_Dyn;
    loop {
        let item = unsafe { *entry };
        match item.d_tag {
            libc::DT_NULL => break,
            libc::DT_RELA => table = item.d_val as usize,
            libc::DT_RELASZ => bytes = item.d_val as usize,
            _ => {}
        }
        entry = unsafe { entry.add(1) };
    }
    if table == 0 || bytes == 0 {
        return;
    }
    // glibc rewrites the dynamic section's addresses to where the object loaded; other loaders leave them relative.
    let first = if table < base { base + table } else { table };
    let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
        .expect("the page size is positive");
    let (from, to) = (first.next_multiple_of(page), (first + bytes) / page * page);
    if to > from {
        unsafe { libc::madvise(from as *mut libc::c_void, to - from, libc::MADV_DONTNEED) };
    }
}

#[cfg(nanocode_text_order)]
unsafe extern "C" fn split_cold_object(
    info: *mut libc::dl_phdr_info,
    _: libc::size_t,
    hot: *mut libc::c_void,
) -> libc::c_int {
    let [start, end] = unsafe { *hot.cast::<[usize; 2]>() };
    let object = unsafe { &*info };
    let headers =
        unsafe { std::slice::from_raw_parts(object.dlpi_phdr, usize::from(object.dlpi_phnum)) };
    if !headers.iter().any(|header| {
        let first = object.dlpi_addr as usize + header.p_vaddr as usize;
        header.p_type == libc::PT_LOAD && (first..first + header.p_memsz as usize).contains(&start)
    }) {
        return 0;
    }
    unsafe {
        release_relocations(object, headers);
        each_read_only_range(info, |first, last, page| {
            let (skip, resume) = (start / page * page, end.next_multiple_of(page));
            for (from, to) in [(first, last.min(skip)), (first.max(resume), last)] {
                for at in (from..to).step_by(2 * SPLIT_PAGES * page) {
                    libc::madvise(
                        at as *mut libc::c_void,
                        (SPLIT_PAGES * page).min(to - at),
                        libc::MADV_DONTDUMP,
                    );
                }
            }
        });
    }
    1
}

pub fn release_file_pages() {
    unsafe { libc::dl_iterate_phdr(Some(release_object), std::ptr::null_mut()) };
}

unsafe extern "C" fn release_object(
    info: *mut libc::dl_phdr_info,
    _: libc::size_t,
    _: *mut libc::c_void,
) -> libc::c_int {
    unsafe {
        each_read_only_range(info, |first, end, _| {
            libc::madvise(first as *mut libc::c_void, end - first, libc::MADV_DONTNEED);
        })
    };
    0
}

unsafe extern "C" fn split_object(
    info: *mut libc::dl_phdr_info,
    _: libc::size_t,
    _: *mut libc::c_void,
) -> libc::c_int {
    unsafe {
        each_read_only_range(info, |first, end, page| {
            for at in (first..end).step_by(2 * SPLIT_PAGES * page) {
                libc::madvise(
                    at as *mut libc::c_void,
                    (SPLIT_PAGES * page).min(end - at),
                    libc::MADV_RANDOM,
                );
            }
        })
    };
    0
}

unsafe fn each_read_only_range(
    info: *mut libc::dl_phdr_info,
    mut apply: impl FnMut(usize, usize, usize),
) {
    let info = unsafe { &*info };
    let vdso = unsafe { libc::getauxval(libc::AT_SYSINFO_EHDR) };
    if vdso != 0 && info.dlpi_addr == vdso {
        return;
    }
    let headers =
        unsafe { std::slice::from_raw_parts(info.dlpi_phdr, usize::from(info.dlpi_phnum)) };
    if headers.iter().any(|header| {
        header.p_type == libc::PT_DYNAMIC
            && unsafe {
                relocates_text((info.dlpi_addr + header.p_vaddr) as *const libc::Elf64_Dyn)
            }
    }) {
        return;
    }
    let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
        .expect("the page size is positive");
    for header in headers
        .iter()
        .filter(|header| header.p_type == libc::PT_LOAD && header.p_flags & libc::PF_W == 0)
    {
        let start = (info.dlpi_addr + header.p_vaddr) as usize;
        let first = start.next_multiple_of(page);
        let end = (start + header.p_filesz as usize) / page * page;
        if end > first {
            apply(first, end, page);
        }
    }
}

const unsafe fn relocates_text(mut entry: *const libc::Elf64_Dyn) -> bool {
    loop {
        let item = unsafe { *entry };
        match item.d_tag {
            libc::DT_NULL => return false,
            libc::DT_TEXTREL => return true,
            libc::DT_FLAGS if item.d_val & libc::DF_TEXTREL != 0 => return true,
            _ => entry = unsafe { entry.add(1) },
        }
    }
}

pub fn exit(code: ExitCode) -> ! {
    match (0..=u8::MAX).find(|&status| ExitCode::from(status) == code) {
        Some(status) => std::process::exit(i32::from(status)),
        None => unsafe { libc::abort() },
    }
}
