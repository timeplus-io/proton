#pragma once

namespace DB::SPLK
{

enum class OpCode : uint8_t
{
    CloneChannel = 248,
    Compressed = 249,
    AckRange = 250,
    Ack = 251,
    Event = 252,
    AbandonChannel = 253,
    RegisterChannel = 254,
    Timezone = 255,
};

}
