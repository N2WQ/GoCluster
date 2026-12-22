#!/usr/bin/env perl
# Runs the unmodified pinned DXSpider module graph in an isolated site. The only
# adapter is a socket sink: actual Msg/ExtMsg framing, DXProt validation/handlers,
# DXUser storage, and Route objects execute normally. This is receiver-component
# interoperability evidence, not a running production DXSpider daemon.
use strict;
use warnings;
no warnings "once";
use File::Path qw(make_path);
use File::Copy qw(copy);
use File::Spec;
use JSON::PP;

BEGIN {
    die "DXSPIDER_ROOT and DXSPIDER_TEST_STATE required\n"
        unless $ENV{DXSPIDER_ROOT} && $ENV{DXSPIDER_TEST_STATE};
    unshift @INC, "$ENV{DXSPIDER_ROOT}/perl", "$ENV{GOCLUSTER_ROOT}/peer/testdata/dxspider";
    $main::root = $ENV{DXSPIDER_TEST_STATE};
    $main::data = "$main::root/data";
    $main::local_data = "$main::root/local_data";
    # DXHash inspects local_data while loading the protocol modules.
    make_path($main::local_data);
    $main::system = "$main::root/sys";
    $main::is_win = 1;
    $main::systime = time;
    $main::systime_daystart = int($main::systime / 86400) * 86400;
    $main::starttime = $main::systime;
    $main::lang = 'en';
    $main::version = 1.57;
    $main::build = 633;
    $main::gitbranch = 'mojo';
    $main::gitversion = '3e9b362';
    $main::clusteraddr = '198.51.100.1';
}

use DXProt;
use ExtMsg;
use DXMsg;
use Route::User;
$DXDebug::no_stdout = 1;
make_path($main::data, $main::local_data, "$main::local_data/log", "$main::local_data/debug");
copy("$ENV{DXSPIDER_ROOT}/data/prefix_data.pl", "$main::data/prefix_data.pl") or die "copy prefix data: $!";
my $prefix_error = Prefix::init();
die $prefix_error if $prefix_error;
# The newer receiver requires SQLite for A/C/D. Keep its startup output
# out of the JSON stream and use a fresh isolated site for each hop.
my $site = shift @ARGV || '';
if ($site) {
    die "invalid site" unless $site eq 'GB7REF' || $site eq 'GB7XYZ';
    $main::mycall = $site;
    $main::gitversion = '83bb149';
    $main::build = 46;
    $main::userdsn = "dbi:SQLite:dbname=$main::local_data/dxusers.db";
    local *STDOUT;
    open STDOUT, '>&', \*STDERR or die $!;
    DXUser::init(3);
} else {
    DXUser::init(1);
}

package CaptureSocket;
sub new { bless { output => [] }, shift }
sub write { my ($self, $bytes) = @_; push @{$self->{output}}, $bytes; return $self }
sub close_gracefully { }
sub on { }
sub timeout { }
sub start { }
sub peerhost { '203.0.113.2' }
sub peerport { 50123 }
sub sockhost { '198.51.100.1' }

package main;
my $json = JSON::PP->new->canonical;
$| = 1;
my ($channel, $transport, $sink, $relay, $relay_sink);

# Use the real listener prompt and incoming node startup. Only the stream
# is substituted. Joining writes verbatim matters: the login prompt has no
# line ending, even when the PC18 banner arrives in a later socket write.
sub login_wire {
    my ($call, $user) = @_;
    my $server = ExtMsg->new(sub {
        $transport = shift;
        return (sub {
            my ($conn, $message) = @_;
            if ($message =~ /^A([^|]+)\|(.+)$/) {
                die "unexpected login" unless $1 eq $call;
                $channel = DXProt->new($call, $conn, $user);
                $channel->start($2, 'A');
                return;
            }
            $message =~ s/^I[^|]+\|// or die "unexpected ExtMsg dispatch";
            $channel->normal($message);
        }, undef);
    });
    {
        no warnings 'redefine';
        local *Mojo::IOLoop::Stream::new = sub { $sink };
        $server->new_client($sink);
    }
    $transport->_rcv("$call\r\n");
    my $wire = join('', @{$sink->{output}});
    $sink->{output} = [];
    return $wire;
}

sub setup {
    my ($request) = @_;
    die "receiver already initialized" if $channel;
    my $local_user = DXUser->new($main::mycall);
    $local_user->sort('S'); $local_user->put;
    DXProt::init();
    $main::routeroot = Route::Node->new($main::mycall, $main::version*100+5300, Route::here(1));
    # Match cluster.pl's normal channel boundary with the unmodified receiver
    # routines. Constructing DXProt directly used to bypass this login step.
    my $call = DXUtil::normalise_call(uc($request->{call} || 'G0CLTR'));
    die "invalid normalized receiver login" unless $call && DXUtil::is_callsign($call);
    my $user = DXUser->new($call);
    if ($request->{login}) {
        if ($site) {
            $main::build = 940;
            $main::gitversion = '83bb1495[r]';
        }
        $user->sort('S');
        $main::passwdreq = 1 if $request->{require_password};
        $user->passwd($request->{stored_password}) if defined $request->{stored_password};
        $user->put;
        $sink = CaptureSocket->new;
        return login_wire($call, $user);
    }
    $user->sort($request->{sort} || 'A');
    $user->wantpc9x(defined $request->{wantpc9x} ? $request->{wantpc9x} : 1);
    $user->put;
    $sink = CaptureSocket->new;
    $transport = ExtMsg->new(sub {
        my ($conn, $message) = @_;
        $message =~ s/^I[^|]+\|// or die "unexpected ExtMsg dispatch";
        $channel->normal($message);
    });
    $transport->{sock} = $sink;
    $transport->{peerhost} = '203.0.113.2';
    $transport->{sockhost} = '198.51.100.1';
    $transport->{state} = 'C';
    $transport->{call} = $call;
    $channel = DXProt->new($call, $transport, $user);
    $channel->{outbound} = $request->{outbound} ? 1 : 0;
    $channel->{state} = 'init';
    $channel->{do_pc9x} = 0;
    $channel->{pingave} = 0;
    if ($site eq 'GB7REF') {
        # Capture only the broadcasts generated by the real DXProt handler.
        my $neighbor = DXUser->new('GB7XYZ');
        $neighbor->sort('S');
        $neighbor->wantpc9x(1);
        $neighbor->put;
        $relay_sink = CaptureSocket->new;
        my $conn = ExtMsg->new(sub {});
        @{$conn}{qw(sock state call peerhost sockhost)} = ($relay_sink, 'C', 'GB7XYZ', '203.0.113.9', '198.51.100.1');
        $relay = DXProt->new('GB7XYZ', $conn, $neighbor);
        $relay->{state} = 'normal';
        $relay->{do_pc9x} = 1;
    }
    $channel->sendinit if !$channel->{outbound};
}

sub snapshot {
    my ($calls) = @_;
    my %nodes;
    my %users;
    my %route_nodes;
    my %route_users;
    for my $call (@{$calls || []}, $channel->{call}) {
        my $route = Route::get($call);
        if ($route) {
            $nodes{$call} = { map { $_ => $route->{$_} } grep { exists $route->{$_} } qw(call version build ip flags lastid users nodes parent K gitbranch gitversion) };
        }
        for my $typed ([Route::Node::get($call), \%route_nodes], [Route::User::get($call), \%route_users]) {
            my ($value, $destination) = @$typed;
            $destination->{$call} = { map { $_ => $value->{$_} } grep { exists $value->{$_} } qw(call version build ip flags lastid users nodes parent K gitbranch gitversion) } if $value;
        }
        my $user = DXUser::get_current($call);
        if ($user) {
            $users{$call} = { map { $_ => $user->{$_} } grep { exists $user->{$_} } qw(call sort version build K) };
        }
    }
    my @output = map { my $s = $_; $s =~ s/\r?\n$//; $s } @{$sink->{output}};
    $sink->{output} = [];
    my @forwarded;
    if ($relay_sink) {
        @forwarded = map { my $s = $_; $s =~ s/\r?\n$//; $s } @{$relay_sink->{output}};
        $relay_sink->{output} = [];
    }
    return {
        forwarded => \@forwarded,
        tx => \@output,
        channel => { map { $_ => $channel->{$_} } grep { exists $channel->{$_} } qw(call sort state version build do_pc9x do_pc91) },
        routes => \%nodes, users => \%users, route_nodes => \%route_nodes, route_users => \%route_users,
        node_total => Route::Node::count(), user_total => Route::User::count(),
        received_bytes => $transport->{datain}, received_lines => $transport->{linesin},
    };
}

while (my $line = <STDIN>) {
    my $request = $json->decode($line);
    # Raw-role oracles deliberately bypass login normalization. These calls
    # observe unmodified receiver routines, not a rewritten Go-side grammar.
    if (($request->{command} || '') eq 'raw_callsign') {
        my $call = $request->{call} // '';
        print $json->encode({ normalized => $call, valid => DXUtil::is_callsign($call) ? JSON::PP::true : JSON::PP::false }), "\n";
        next;
    }
    if (($request->{command} || '') eq 'decode_pc92_entry') {
        my @entry = DXProt::_decode_pc92_call($request->{entry} // '');
        print $json->encode({ normalized => $entry[0] || '', valid => @entry ? JSON::PP::true : JSON::PP::false }), "\n";
        next;
    }
    if (($request->{command} || '') eq 'normalise') {
        my $call = DXUtil::normalise_call(uc($request->{call} || ''));
        print $json->encode({ normalized => $call || '', valid => ($call && DXUtil::is_callsign($call)) ? JSON::PP::true : JSON::PP::false }), "\n";
        next;
    }
    if (($request->{command} || '') eq 'login_reply') {
        # Replay the actual client bytes. In particular, never manufacture
        # an empty password line for a client that sent nothing.
        $transport->_rcv($request->{wire});
        print $json->encode({ login_wire => join('', @{$sink->{output}}) }), "\n";
        $sink->{output} = [];
        next;
    }
    if (($request->{command} || '') eq 'init') {
        my $wire = setup($request);
        if ($request->{login}) {
            print $json->encode({ login_wire => $wire }), "\n";
            next;
        }
    } elsif (($request->{command} || '') eq 'frame') {
        die "receiver not initialized" unless $channel;
        $main::systime = $request->{at} || time;
        $main::systime_daystart = int($main::systime / 86400) * 86400;
        my $wire = $request->{line} . "\r\n";
        my $chunk = $request->{chunk} || 4096;
        while (length $wire) {
            $transport->_rcv(substr($wire, 0, $chunk, ''));
        }
    } elsif (($request->{command} || '') ne 'snapshot') {
        die "unknown receiver command";
    }
    print $json->encode(snapshot($request->{calls})), "\n";
}
DXUser::sync();
