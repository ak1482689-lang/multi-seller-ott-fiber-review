"""Opt-in shell-builtin parser for the same two exact native focus fields.

Only dumpsys is external. Data is read through a quoted variable expansion,
never evaluated as shell code. Both unique fields and their record/user tokens
must be valid before the caller may append its one finite input operation.
"""


def foreground_steps():
    return [
        'set -e',
        'w="$(toybox timeout -s KILL 1 dumpsys window displays)"',
        '''focus_count=0; app_count=0
check_record() {
    record_id=${record#"$prefix"}
    [ "$record_id" != "$record" ] || exit 1
    case "$record_id" in ''|*[!A-Za-z0-9]*) exit 1 ;; esac
    user_id=${user#u}
    [ "$user_id" != "$user" ] || exit 1
    case "$user_id" in ''|*[!0-9]*) exit 1 ;; esac
    case "$component" in com.jio.home/*) ;; *) exit 1 ;; esac
}
while IFS=' \t' read -r record user component remainder; do
    case "$record" in
        mCurrentFocus=*)
            [ "$focus_count" -eq 0 ] || exit 1
            focus_count=1; prefix='mCurrentFocus=Window{'; check_record ;;
        mFocusedApp=*)
            [ "$app_count" -eq 0 ] || exit 1
            app_count=1; prefix='mFocusedApp=ActivityRecord{'; check_record ;;
    esac
done <<JIO_FOREGROUND_RECORDS
$w
JIO_FOREGROUND_RECORDS
[ "$focus_count" -eq 1 ]; [ "$app_count" -eq 1 ]''',
    ]
